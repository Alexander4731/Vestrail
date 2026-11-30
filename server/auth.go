package server

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"fmt"
	"log"
	"math/big"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/golang-jwt/jwt/v5"
	"golang.org/x/crypto/bcrypt"

	"github.com/Alexander4731/Vestrail/internal/env"
)

const (
	adminUsername        = "Vestrail"
	legacyAdminUsername  = "ARTEX"
	authCookieName       = "vestrail_token"
	legacyAuthCookieName = "artex_token"
	jwtKeyFilename       = "jwt.key"
	authPassKey          = "auth.password_hash"
	authEpochKey         = "auth.session_epoch"
	jwtTTL               = 7 * 24 * time.Hour
	keyChars             = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"

	// 下限与 setup 页的前端校验一致——校验只放在前端等于没放，直接打 API 就能
	// 绕过。上限是 bcrypt 的硬限制：超过 72 字节 GenerateFromPassword 会返回
	// ErrPasswordTooLong，提前挡掉好过让用户收到一句含义不明的「密码加密失败」。
	minPasswordRunes = 8
	maxPasswordBytes = 72
)

// errDataSourceUnavailable 是密码相关读操作失败时统一的回复。这些 handler 绝不能
// 把"读不到"当成"没有设置"：authInit 曾因此在数据库报错时放行，让未认证请求覆盖
// 掉已有的管理员密码。
const errDataSourceUnavailable = "数据源暂时不可用，请稍后重试"

// validatePassword 返回空串表示通过，否则返回可直接展示给用户的中文原因。
func validatePassword(pw string) string {
	if utf8.RuneCountInString(pw) < minPasswordRunes {
		return fmt.Sprintf("密码长度至少 %d 位", minPasswordRunes)
	}
	if len(pw) > maxPasswordBytes {
		return fmt.Sprintf("密码长度不能超过 %d 字节", maxPasswordBytes)
	}
	return ""
}

// loadOrCreateJWTKey reads the 32-byte signing key from keyDir/jwt.key. keyDir is
// the project base dir (next to the executable), NOT the browsable workspace root
// (dataDir) — the signing key must never be listable/downloadable via the file
// manager. Legacy installs kept it at dataDir/jwt.key; if present there and not yet
// at the new location, it is migrated (key preserved, so sessions stay valid) and
// the old file removed so it disappears from the workspace. On first run a random
// key is generated and persisted.
func loadOrCreateJWTKey(keyDir, dataDir string) ([]byte, error) {
	path := filepath.Join(keyDir, jwtKeyFilename)
	// one-time migration out of the old in-workspace location.
	if legacy := filepath.Join(dataDir, jwtKeyFilename); legacy != path {
		if _, err := os.Stat(path); os.IsNotExist(err) {
			if data, rerr := os.ReadFile(legacy); rerr == nil {
				if werr := os.WriteFile(path, data, 0o600); werr == nil {
					_ = os.Remove(legacy)
					log.Printf("[auth] JWT key 已从 %s 迁移到 %s（移出可浏览工作区）", legacy, path)
				}
			}
		}
	}
	if data, err := os.ReadFile(path); err == nil && len(strings.TrimSpace(string(data))) >= 32 {
		return []byte(strings.TrimSpace(string(data))), nil
	}
	buf := make([]byte, 32)
	for i := range buf {
		n, err := rand.Int(rand.Reader, big.NewInt(int64(len(keyChars))))
		if err != nil {
			return nil, fmt.Errorf("generate jwt key: %w", err)
		}
		buf[i] = keyChars[n.Int64()]
	}
	if err := os.WriteFile(path, buf, 0600); err != nil {
		return nil, fmt.Errorf("write jwt key: %w", err)
	}
	log.Printf("[auth] 新 JWT key 已写入 %s", path)
	return buf, nil
}

// signJWT issues a 7-day HS256 token for user Vestrail.
func signJWT(key []byte, epoch ...string) (string, error) {
	version := ""
	if len(epoch) > 0 {
		version = epoch[0]
	}
	return jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.RegisteredClaims{
		ID:        version + ":" + rand.Text(),
		Subject:   adminUsername,
		ExpiresAt: jwt.NewNumericDate(time.Now().Add(jwtTTL)),
		IssuedAt:  jwt.NewNumericDate(time.Now()),
	}).SignedString(key)
}

// verifyJWT returns true when tokenStr is a valid, non-expired HS256 token.
func verifyJWT(tokenStr string, key []byte, epoch ...string) bool {
	claims, valid := jwtClaims(tokenStr, key)
	version := ""
	if len(epoch) > 0 {
		version = epoch[0]
	}
	tokenEpoch, _, _ := strings.Cut(claims.ID, ":")
	return valid && tokenEpoch == version
}

func jwtClaims(tokenStr string, key []byte) (*jwt.RegisteredClaims, bool) {
	claims := &jwt.RegisteredClaims{}
	t, err := jwt.ParseWithClaims(tokenStr, claims, func(t *jwt.Token) (any, error) {
		return key, nil
	}, jwt.WithValidMethods([]string{"HS256"}), jwt.WithExpirationRequired())
	return claims, err == nil && t.Valid &&
		(claims.Subject == adminUsername || claims.Subject == legacyAdminUsername)
}

// extractToken reads the JWT from Authorization: Bearer header,
// or the server's HttpOnly cookie (including SSE requests).
func extractToken(r *http.Request) string {
	if h := r.Header.Get("Authorization"); strings.HasPrefix(h, "Bearer ") {
		return strings.TrimPrefix(h, "Bearer ")
	}
	for _, name := range []string{authCookieName, legacyAuthCookieName} {
		if c, err := r.Cookie(name); err == nil && c.Value != "" {
			return c.Value
		}
	}
	return ""
}

func (s *Server) validAuth(r *http.Request) (bool, error) {
	if s.m == nil || s.m.pg == nil {
		return false, fmt.Errorf("身份验证存储不可用")
	}
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	epoch, _, err := s.m.pg.GetSettingContext(ctx, authEpochKey)
	return err == nil && s.validSession(extractToken(r), epoch), err
}

func (s *Server) validSession(token, epoch string) bool {
	if !verifyJWT(token, s.jwtKey, epoch) {
		return false
	}
	s.authMu.Lock()
	defer s.authMu.Unlock()
	return !s.revokedSessions[sha256.Sum256([]byte(token))].After(time.Now())
}

func configuredTrustedProxies() []netip.Prefix {
	raw := strings.TrimSpace(env.Get("VESTRAIL_TRUSTED_PROXIES"))
	if raw == "" {
		return nil
	}
	prefixes := make([]netip.Prefix, 0)
	for entry := range strings.SplitSeq(raw, ",") {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		if addr, err := netip.ParseAddr(entry); err == nil && addr.Zone() == "" {
			addr = addr.Unmap()
			prefixes = append(prefixes, netip.PrefixFrom(addr, addr.BitLen()))
			continue
		}
		prefix, err := netip.ParsePrefix(entry)
		if err != nil {
			log.Printf("[auth] 忽略无效的 VESTRAIL_TRUSTED_PROXIES 条目 %q", entry)
			continue
		}
		prefixes = append(prefixes, prefix.Masked())
	}
	return prefixes
}

func trustsForwardedHeaders(r *http.Request, proxies ...netip.Prefix) bool {
	remote, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return false
	}
	ip, err := netip.ParseAddr(remote)
	if err != nil {
		return false
	}
	ip = ip.WithZone("")
	if proxies == nil {
		return ip.IsLoopback()
	}
	for _, prefix := range proxies {
		if prefix.Contains(ip) || prefix.Contains(ip.Unmap()) {
			return true
		}
	}
	return false
}

func requestUsesHTTPS(r *http.Request, proxies ...netip.Prefix) bool {
	return r.TLS != nil || (trustsForwardedHeaders(r, proxies...) && r.Header.Get("X-Forwarded-Proto") == "https")
}

func allowedOrigin(r *http.Request, proxies ...netip.Prefix) bool {
	origin := r.Header.Get("Origin")
	if origin == "" {
		return r.Header.Get("Sec-Fetch-Site") != "cross-site"
	}
	u, err := url.Parse(origin)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil {
		return false
	}
	scheme := "http"
	if requestUsesHTTPS(r, proxies...) {
		scheme = "https"
	}
	host := r.Host
	if forwarded := r.Header.Get("X-Forwarded-Host"); forwarded != "" && trustsForwardedHeaders(r, proxies...) {
		host = forwarded
	}
	return u.Scheme == scheme && strings.EqualFold(u.Host, host) && u.Path == "" && u.RawQuery == "" && u.Fragment == ""
}

func setAuthCookie(w http.ResponseWriter, r *http.Request, token string, proxies ...netip.Prefix) {
	age := int(jwtTTL.Seconds())
	if token == "" {
		age = -1
	}
	secure := requestUsesHTTPS(r, proxies...)
	http.SetCookie(w, &http.Cookie{Name: authCookieName, Value: token, Path: "/", MaxAge: age,
		HttpOnly: true, Secure: secure, SameSite: http.SameSiteLaxMode})
	// Delete the old cookie on both login and logout, so a stale legacy session
	// cannot become active again after the new cookie is removed.
	http.SetCookie(w, &http.Cookie{Name: legacyAuthCookieName, Value: "", Path: "/", MaxAge: -1,
		HttpOnly: true, Secure: secure, SameSite: http.SameSiteLaxMode})
	w.Header().Set("Cache-Control", "no-store")
}

func (s *Server) authLogout(w http.ResponseWriter, r *http.Request) {
	token := extractToken(r)
	if claims, valid := jwtClaims(token, s.jwtKey); valid {
		s.authMu.Lock()
		if s.revokedSessions == nil {
			s.revokedSessions = make(map[[32]byte]time.Time)
		}
		now := time.Now()
		for id, expires := range s.revokedSessions {
			if !expires.After(now) {
				delete(s.revokedSessions, id)
			}
		}
		s.revokedSessions[sha256.Sum256([]byte(token))] = claims.ExpiresAt.Time
		s.authMu.Unlock()
	}
	setAuthCookie(w, r, "", s.trustedProxies...)
	writeJSON(w, 200, map[string]bool{"ok": true})
}

// requireAuth wraps h with JWT validation.
// /api/auth/* and /api/health are exempt.
func (s *Server) requireAuth(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		if r.Method != http.MethodGet && r.Method != http.MethodHead && r.Method != http.MethodOptions && !allowedOrigin(r, s.trustedProxies...) {
			writeErr(w, 403, "请求来源不受信任")
			return
		}
		p := r.URL.Path
		if strings.HasPrefix(p, "/api/auth/") || p == "/api/health" {
			h.ServeHTTP(w, r)
			return
		}
		tok := extractToken(r)
		if tok == "" {
			writeErr(w, 401, "未授权")
			return
		}
		valid, err := s.validAuth(r)
		if err != nil {
			writeJSON(w, 503, map[string]string{"error": errDataSourceUnavailable, "code": "auth_store_unavailable"})
			return
		}
		if !valid {
			writeErr(w, 401, "token 无效或已过期")
			return
		}
		h.ServeHTTP(w, r)
	})
}

// GET /api/auth/status — reports whether the admin password has been initialised.
// 读失败必须回 503 而不是 initialized:false：前端在 initialized:false 时会把用户
// 送到 /setup 去设置密码（login/page.tsx），把数据库故障包装成 200 等于把用户往
// 覆盖已有密码的路上推。
func (s *Server) authStatus(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	pg := s.pg(w)
	if pg == nil {
		return
	}
	values, err := pg.GetSettings([]string{authPassKey, authEpochKey})
	if err != nil {
		writeErr(w, 503, errDataSourceUnavailable)
		return
	}
	writeJSON(w, 200, map[string]any{"initialized": values[authPassKey] != "", "authenticated": s.validSession(extractToken(r), values[authEpochKey])})
}

// POST /api/auth/init — sets the password for the first time; rejected if already set.
func (s *Server) authInit(w http.ResponseWriter, r *http.Request) {
	pg := s.pg(w)
	if pg == nil {
		return
	}
	existing, _, err := pg.GetSetting(authPassKey)
	if err != nil {
		writeErr(w, 503, errDataSourceUnavailable)
		return
	}
	if existing != "" {
		writeErr(w, 403, "密码已设置")
		return
	}
	var req struct {
		Password string `json:"password"`
	}
	if err := decode(w, r, &req); err != nil || req.Password == "" {
		writeBodyDecodeError(w, err, "密码不能为空")
		return
	}
	if msg := validatePassword(req.Password); msg != "" {
		writeErr(w, 400, msg)
		return
	}
	hash, err := bcrypt.GenerateFromPassword([]byte(req.Password), bcrypt.DefaultCost)
	if err != nil {
		writeErr(w, 500, "密码加密失败")
		return
	}
	// 用 INSERT ... ON CONFLICT DO NOTHING 而不是 upsert：上面那次 GetSetting 只是
	// 快速失败路径，真正"仅首次可设"的保证落在主键约束上。bcrypt 要跑几十毫秒，
	// 这期间别的请求完全可能先把密码设好，而读检查本身也可能因故障而失效。
	inserted, err := pg.InsertSettingIfAbsent(authPassKey, string(hash))
	if err != nil {
		writeErr(w, 500, "保存失败: "+err.Error())
		return
	}
	if !inserted {
		writeErr(w, 403, "密码已设置")
		return
	}
	tok, err := signJWT(s.jwtKey)
	if err != nil {
		writeErr(w, 500, "token 生成失败")
		return
	}
	setAuthCookie(w, r, tok, s.trustedProxies...)
	writeJSON(w, 200, map[string]bool{"ok": true})
}

// POST /api/auth/change-password — changes the admin password. Requires a valid
// token (this route is under /api/auth/* which requireAuth exempts, so the token
// is validated here) AND the current password.
func (s *Server) authChangePassword(w http.ResponseWriter, r *http.Request) {
	pg := s.pg(w)
	if pg == nil {
		return
	}
	valid, authErr := s.validAuth(r)
	if authErr != nil {
		writeErr(w, 503, errDataSourceUnavailable)
		return
	}
	if !valid {
		writeErr(w, 401, "未授权")
		return
	}
	var req struct {
		OldPassword string `json:"old_password"`
		NewPassword string `json:"new_password"`
	}
	if err := decode(w, r, &req); err != nil {
		writeBodyDecodeError(w, err, "请求格式错误")
		return
	}
	if req.NewPassword == "" {
		writeErr(w, 400, "新密码不能为空")
		return
	}
	if msg := validatePassword(req.NewPassword); msg != "" {
		writeErr(w, 400, msg)
		return
	}
	hash, ok, err := pg.GetSetting(authPassKey)
	if err != nil {
		writeErr(w, 503, errDataSourceUnavailable)
		return
	}
	if !ok || hash == "" {
		writeErr(w, 403, "密码未初始化，请先设置密码")
		return
	}
	if err := bcrypt.CompareHashAndPassword([]byte(hash), []byte(req.OldPassword)); err != nil {
		writeErr(w, 401, "当前密码错误")
		return
	}
	newHash, err := bcrypt.GenerateFromPassword([]byte(req.NewPassword), bcrypt.DefaultCost)
	if err != nil {
		writeErr(w, 500, "密码加密失败")
		return
	}
	epoch := rand.Text()
	changed, err := pg.CompareAndSetPassword(r.Context(), authPassKey, authEpochKey, hash, string(newHash), epoch)
	if err != nil {
		writeErr(w, 500, "保存失败: "+err.Error())
		return
	}
	if !changed {
		writeJSON(w, 409, map[string]string{"error": "密码已被修改，请重新登录", "code": "password_changed"})
		return
	}
	tok, err := signJWT(s.jwtKey, epoch)
	if err != nil {
		writeErr(w, 500, "token 生成失败")
		return
	}
	setAuthCookie(w, r, tok, s.trustedProxies...)
	writeJSON(w, 200, map[string]bool{"ok": true})
}

// POST /api/auth/login — validates username/password and returns a JWT.
func (s *Server) authLogin(w http.ResponseWriter, r *http.Request) {
	if retryAfter := s.loginRetryAfter(r); retryAfter > 0 {
		w.Header().Set("Retry-After", strconv.Itoa(retryAfter))
		writeErr(w, 429, "登录尝试过于频繁，请稍后重试")
		return
	}
	pg := s.pg(w)
	if pg == nil {
		return
	}
	var req struct {
		Username string `json:"username"`
		Password string `json:"password"`
	}
	if err := decode(w, r, &req); err != nil {
		writeBodyDecodeError(w, err, "请求格式错误")
		return
	}
	if req.Username != adminUsername && req.Username != legacyAdminUsername {
		writeErr(w, 401, "用户名或密码错误")
		return
	}
	values, err := pg.GetSettings([]string{authPassKey, authEpochKey})
	if err != nil {
		writeErr(w, 503, errDataSourceUnavailable)
		return
	}
	hash := values[authPassKey]
	if hash == "" {
		writeErr(w, 403, "密码未初始化，请先设置密码")
		return
	}
	if err := bcrypt.CompareHashAndPassword([]byte(hash), []byte(req.Password)); err != nil {
		writeErr(w, 401, "用户名或密码错误")
		return
	}
	tok, err := signJWT(s.jwtKey, values[authEpochKey])
	if err != nil {
		writeErr(w, 500, "token 生成失败")
		return
	}
	setAuthCookie(w, r, tok, s.trustedProxies...)
	writeJSON(w, 200, map[string]bool{"ok": true})
}

type loginAttempts struct {
	count int
	until time.Time
}

func (s *Server) allowLogin(r *http.Request) bool {
	return s.loginRetryAfter(r) == 0
}

func (s *Server) loginRetryAfter(r *http.Request) int {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		host = r.RemoteAddr
	}
	s.authMu.Lock()
	defer s.authMu.Unlock()
	if s.loginAttempts == nil {
		s.loginAttempts = make(map[string]loginAttempts)
	}
	now := time.Now()
	var earliest time.Time
	for ip, attempt := range s.loginAttempts {
		if !attempt.until.After(now) {
			delete(s.loginAttempts, ip)
		} else if earliest.IsZero() || attempt.until.Before(earliest) {
			earliest = attempt.until
		}
	}
	a := s.loginAttempts[host]
	if a.count == 0 {
		if len(s.loginAttempts) >= 1024 {
			return int((earliest.Sub(now) + time.Second - 1) / time.Second)
		}
		a.until = now.Add(time.Minute)
	}
	if a.count >= 10 {
		return int((a.until.Sub(now) + time.Second - 1) / time.Second)
	}
	a.count++
	s.loginAttempts[host] = a
	return 0
}
