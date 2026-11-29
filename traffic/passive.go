package traffic

import (
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"log"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
)

// PassiveSignal represents one deduplicated diagnostic signal observed passively
// on captured proxy HTTP flows (zero extra active requests sent to the target).
type PassiveSignal struct {
	ExchangeID string `json:"exchange_id"`
	Host       string `json:"host"`
	URL        string `json:"url"`
	Category   string `json:"category"` // secret_exposure | debug_trace | js_endpoint | sourcemap | honeypot_suspected | rate_limited
	Summary    string `json:"summary"`
	Timestamp  int64  `json:"ts"`
}

type passiveSample struct {
	id       string
	host     string
	path     string
	url      string
	status   int
	respHead http.Header
	body     string
	ts       int64
}

type hostAnomalyState struct {
	distinct200Paths map[string]string // path -> body hash
	flaggedHoneypot  bool
	consec429        int
	backoffUntil     time.Time
	lastSeen         time.Time
	window           int
	successes        int
}

type passiveEngine struct {
	ch        chan passiveSample
	stop      chan struct{}
	done      chan struct{}
	db        *sql.DB
	writeMu   *sync.Mutex // shared with traffic recording and transactional deletion
	once      sync.Once
	mu        sync.RWMutex
	seen      map[string]string // dedup hash -> host, including signals evicted from the UI
	seenOrder []string
	signals   []PassiveSignal
	hosts     map[string]*hostAnomalyState
}

const (
	maxPassiveSignals = 120
	passiveBodyLimit  = 128 * 1024
	maxPassiveHosts   = 1024
	maxPassiveDedup   = 4096
)

func (pe *passiveEngine) hostLocked(host string) *hostAnomalyState {
	if state := pe.hosts[host]; state != nil {
		state.lastSeen = time.Now()
		return state
	}
	if len(pe.hosts) >= maxPassiveHosts {
		var oldest string
		var at time.Time
		for key, state := range pe.hosts {
			if oldest == "" || state.lastSeen.Before(at) {
				oldest, at = key, state.lastSeen
			}
		}
		delete(pe.hosts, oldest)
	}
	state := &hostAnomalyState{distinct200Paths: make(map[string]string), lastSeen: time.Now()}
	pe.hosts[host] = state
	return state
}

// Linear-time RE2 patterns (Go regexp guarantees O(N) without backtracking).
var (
	rePassiveAWSKey     = regexp.MustCompile(`\b(?:AKIA|ASIA)[0-9A-Z]{16}\b`)
	rePassivePrivateKey = regexp.MustCompile(`-----BEGIN (?:RSA |EC |OPENSSH )?PRIVATE KEY-----`)
	rePassiveJWT        = regexp.MustCompile(`\beyJ[A-Za-z0-9_-]{12,}\.[A-Za-z0-9_-]{12,}\.[A-Za-z0-9_-]{12,}\b`)
	rePassiveConnDSN    = regexp.MustCompile(`\b(?:postgres|postgresql|mysql|mongodb|redis)://[^\s"'<>]{8,80}`)
	rePassiveStackTrace = regexp.MustCompile(`(?:Traceback \(most recent call last\)|SQL syntax.*?MySQL|ORA-[0-9]{5}|org\.springframework\.|java\.lang\.[A-Za-z]+Exception|Werkzeug Debugger|SQLSTATE\[[0-9A-Z]+\])`)
	rePassiveAPIRoute   = regexp.MustCompile(`["']((?:/api|/v[1-9]|/graphql|/internal|/admin|/actuator)[/a-zA-Z0-9_.-]{2,64})["']`)
	rePassiveSourceMap  = regexp.MustCompile(`//#\s*sourceMappingURL=([^\s]+\.map)`)
)

func newPassiveEngine() *passiveEngine {
	pe := &passiveEngine{
		ch:    make(chan passiveSample, 256),
		stop:  make(chan struct{}),
		done:  make(chan struct{}),
		seen:  make(map[string]string),
		hosts: make(map[string]*hostAnomalyState),
	}
	go pe.loop()
	return pe
}

func (pe *passiveEngine) close() {
	if pe == nil {
		return
	}
	pe.once.Do(func() { close(pe.stop) })
	<-pe.done
}

func (pe *passiveEngine) enqueue(s passiveSample) {
	if pe == nil {
		return
	}
	// Fast synchronous AIMD / rate-limit tracking under lightweight lock.
	if s.host != "" {
		pe.mu.Lock()
		st := pe.hostLocked(strings.ToLower(s.host))
		if s.status == 429 || s.status == 503 {
			if st.window > 0 {
				st.window = max(1, st.window/2)
			}
			st.successes = 0
			st.consec429++
			delay := min(time.Duration(1<<min(st.consec429-1, 4))*250*time.Millisecond, 3*time.Second)
			if raw := s.respHead.Get("Retry-After"); raw != "" {
				if seconds, err := strconv.ParseInt(raw, 10, 64); err == nil && seconds > 0 {
					delay = max(delay, time.Duration(min(seconds, 3600))*time.Second)
				} else if at, err := http.ParseTime(raw); err == nil {
					delay = max(delay, min(time.Until(at), time.Hour))
				}
			}
			st.backoffUntil = time.Now().Add(delay)
		} else if s.status >= 200 && s.status < 400 {
			st.consec429 = 0
			// A response already in flight must not erase a Retry-After deadline.
			if time.Now().After(st.backoffUntil) {
				st.backoffUntil = time.Time{}
				st.successes++
				if st.window > 0 && st.successes >= st.window {
					st.window++
					st.successes = 0
				}
			}
		}
		pe.mu.Unlock()
	}
	select {
	case pe.ch <- s:
	default:
		// Ring-drop on extreme burst: never block proxy recording.
	}
}

func (pe *passiveEngine) hostBackoffRemaining(host string) time.Duration {
	if pe == nil || host == "" {
		return 0
	}
	pe.mu.RLock()
	defer pe.mu.RUnlock()
	st := pe.hosts[host]
	if st == nil || st.backoffUntil.IsZero() {
		return 0
	}
	rem := time.Until(st.backoffUntil)
	if rem <= 0 {
		return 0
	}
	return rem
}

func (pe *passiveEngine) addSignal(sig PassiveSignal, dedupKey string) {
	hash := sha256.Sum256([]byte(dedupKey))
	dedupKey = hex.EncodeToString(hash[:])
	pe.mu.Lock()
	if _, dup := pe.seen[dedupKey]; dup {
		pe.mu.Unlock()
		return
	}
	pe.seen[dedupKey] = sig.Host
	pe.seenOrder = append(pe.seenOrder, dedupKey)
	if len(pe.seenOrder) > maxPassiveDedup {
		delete(pe.seen, pe.seenOrder[0])
		pe.seenOrder = pe.seenOrder[1:]
	}
	if len(pe.signals) >= maxPassiveSignals {
		pe.signals = pe.signals[1:]
	}
	pe.signals = append(pe.signals, sig)
	pe.mu.Unlock()
	if pe.db != nil {
		_, err := pe.db.Exec(`INSERT INTO passive_signals(dedup,exchange_id,host,url,category,summary,ts)
 VALUES(?,?,?,?,?,?,?) ON CONFLICT(dedup) DO UPDATE SET exchange_id=excluded.exchange_id,ts=excluded.ts`,
			dedupKey, sig.ExchangeID, sig.Host, sig.URL, sig.Category, sig.Summary, sig.Timestamp)
		if err == nil {
			_, err = pe.db.Exec(`DELETE FROM passive_signals WHERE rowid NOT IN (SELECT rowid FROM passive_signals ORDER BY ts DESC,rowid DESC LIMIT 4096)`)
		}
		if err != nil {
			log.Printf("[traffic] passive signal persistence: %v", err)
		}
	}
}

func (pe *passiveEngine) loop() {
	defer close(pe.done)
	for {
		select {
		case <-pe.stop:
			for {
				select {
				case s := <-pe.ch:
					pe.inspect(s)
				default:
					return
				}
			}
		case s := <-pe.ch:
			pe.inspect(s)
		}
	}
}

func (pe *passiveEngine) hostWindow(host string, capacity int) int {
	if pe == nil {
		return capacity
	}
	pe.mu.Lock()
	defer pe.mu.Unlock()
	state := pe.hostLocked(strings.ToLower(host))
	if state.window == 0 {
		state.window = capacity
	}
	state.window = min(state.window, capacity)
	return state.window
}

func (pe *passiveEngine) restore(database *sql.DB) error {
	if _, err := database.Exec(`CREATE TABLE IF NOT EXISTS passive_signals (
 dedup TEXT PRIMARY KEY,exchange_id TEXT,host TEXT,url TEXT,category TEXT,summary TEXT,ts INTEGER)`); err != nil {
		return err
	}
	rows, err := database.Query(`SELECT p.dedup,p.exchange_id,p.host,p.url,p.category,p.summary,p.ts FROM passive_signals p
 JOIN exchanges e ON e.id=p.exchange_id ORDER BY p.ts DESC,p.rowid DESC LIMIT 120`)
	if err != nil {
		return err
	}
	defer rows.Close()
	var signals []PassiveSignal
	var keys []string
	for rows.Next() {
		var signal PassiveSignal
		var key string
		if err := rows.Scan(&key, &signal.ExchangeID, &signal.Host, &signal.URL, &signal.Category, &signal.Summary, &signal.Timestamp); err != nil {
			return err
		}
		signals = append(signals, signal)
		keys = append(keys, key)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	pe.mu.Lock()
	defer pe.mu.Unlock()
	pe.db = database
	for i := len(signals) - 1; i >= 0; i-- {
		pe.signals = append(pe.signals, signals[i])
		pe.seen[keys[i]] = signals[i].Host
		pe.seenOrder = append(pe.seenOrder, keys[i])
	}
	return nil
}

func (pe *passiveEngine) inspect(s passiveSample) {
	// A queued sample can outlive its exchange. Hold the same lock as deletion
	// from the existence check through persistence and in-memory publication.
	if pe.writeMu != nil {
		pe.writeMu.Lock()
		defer pe.writeMu.Unlock()
	}
	if pe.db != nil {
		var exists bool
		if err := pe.db.QueryRow(`SELECT EXISTS(SELECT 1 FROM exchanges WHERE id=?)`, s.id).Scan(&exists); err != nil {
			log.Printf("[traffic] passive sample lookup: %v", err)
			return
		}
		if !exists {
			return
		}
	}
	host := strings.ToLower(strings.TrimSpace(s.host))
	if host == "" {
		return
	}
	body := s.body
	if len(body) > passiveBodyLimit {
		body = body[:passiveBodyLimit]
	}

	// 1. Deception / Honeypot anomaly detection (e.g., Galah / uniform catch-all 200 mirrors).
	serverHdr := strings.ToLower(s.respHead.Get("Server"))
	if strings.Contains(serverHdr, "galah") || s.respHead.Get("X-Honeypot") != "" {
		pe.addSignal(PassiveSignal{
			ExchangeID: s.id, Host: host, URL: s.url, Category: "honeypot_suspected",
			Summary:   "响应头呈现疑似欺骗/蜜罐特征，请谨慎核实真实业务行为，避免被合成响应误导",
			Timestamp: s.ts,
		}, "hp:hdr:"+host)
	}
	if s.status == 200 && len(body) > 32 && s.path != "" && s.path != "/" {
		sum := sha256.Sum256([]byte(body))
		hashHex := hex.EncodeToString(sum[:8])
		pe.mu.Lock()
		st := pe.hostLocked(host)
		if len(st.distinct200Paths) < 24 {
			st.distinct200Paths[s.path] = hashHex
		}
		sameCount := 0
		for _, h := range st.distinct200Paths {
			if h == hashHex {
				sameCount++
			}
		}
		triggerHP := !st.flaggedHoneypot && sameCount >= 12 && strings.Contains(strings.ToLower(s.respHead.Get("Content-Type")), "json")
		if triggerHP {
			st.flaggedHoneypot = true
		}
		pe.mu.Unlock()
		if triggerHP {
			pe.addSignal(PassiveSignal{
				ExchangeID: s.id, Host: host, URL: s.url, Category: "honeypot_suspected",
				Summary:   "该主机 >=12 个不同路径返回字节级完全一致的 200 JSON 响应（疑似 Soft-404 兜底网关或蜜罐），禁止仅凭 200 状态码认定接口存在",
				Timestamp: s.ts,
			}, "hp:uniform:"+host)
		}
	}

	if body == "" {
		return
	}

	// 2. Credential / secret exposure in response body.
	switch {
	case rePassivePrivateKey.MatchString(body):
		pe.addSignal(PassiveSignal{
			ExchangeID: s.id, Host: host, URL: s.url, Category: "secret_exposure",
			Summary: "响应正文疑似包含私钥块 (PRIVATE KEY)，可用 traffic_get(" + s.id + ") 核实", Timestamp: s.ts,
		}, "sec:pk:"+host+":"+s.path)
	case rePassiveAWSKey.MatchString(body):
		m := rePassiveAWSKey.FindString(body)
		pe.addSignal(PassiveSignal{
			ExchangeID: s.id, Host: host, URL: s.url, Category: "secret_exposure",
			Summary: "响应正文疑似暴露云访问密钥 (" + m[:8] + "…)，见流量 " + s.id, Timestamp: s.ts,
		}, "sec:aws:"+host+":"+m)
	case rePassiveConnDSN.MatchString(body):
		pe.addSignal(PassiveSignal{
			ExchangeID: s.id, Host: host, URL: s.url, Category: "secret_exposure",
			Summary: "响应正文疑似暴露数据库/缓存连接串 DSN，见流量 " + s.id, Timestamp: s.ts,
		}, "sec:dsn:"+host+":"+s.path)
	case strings.Contains(strings.ToLower(s.path), ".js") && rePassiveJWT.MatchString(body):
		pe.addSignal(PassiveSignal{
			ExchangeID: s.id, Host: host, URL: s.url, Category: "secret_exposure",
			Summary: "前端脚本中发现硬编码 JWT 令牌样本，见流量 " + s.id, Timestamp: s.ts,
		}, "sec:jwt:"+host+":"+s.path)
	}

	// 3. Stack trace / framework debug disclosure.
	if m := rePassiveStackTrace.FindString(body); m != "" {
		pe.addSignal(PassiveSignal{
			ExchangeID: s.id, Host: host, URL: s.url, Category: "debug_trace",
			Summary: "响应暴露后端调试栈或数据库报错特征 (" + m + ")，见流量 " + s.id, Timestamp: s.ts,
		}, "dbg:"+host+":"+s.path+":"+m)
	}

	// 4. JS sourceMap & hidden API route extraction.
	ctLower := strings.ToLower(s.respHead.Get("Content-Type"))
	if strings.Contains(ctLower, "javascript") || strings.HasSuffix(strings.ToLower(s.path), ".js") {
		if sm := rePassiveSourceMap.FindStringSubmatch(body); len(sm) == 2 {
			pe.addSignal(PassiveSignal{
				ExchangeID: s.id, Host: host, URL: s.url, Category: "sourcemap",
				Summary: "JS 脚本暴露 SourceMap 映射引用 (" + sm[1] + ")，可检查是否可下载还原前端源码", Timestamp: s.ts,
			}, "smap:"+host+":"+sm[1])
		}
		matches := rePassiveAPIRoute.FindAllStringSubmatch(body, 6)
		if len(matches) > 0 {
			routes := make([]string, 0, len(matches))
			seenR := map[string]bool{}
			for _, m := range matches {
				if len(m) == 2 && !seenR[m[1]] {
					seenR[m[1]] = true
					routes = append(routes, m[1])
				}
			}
			if len(routes) > 0 {
				pe.addSignal(PassiveSignal{
					ExchangeID: s.id, Host: host, URL: s.url, Category: "js_endpoint",
					Summary: "JS 静态提取发现接口路由: " + strings.Join(routes, ", "), Timestamp: s.ts,
				}, "jsroute:"+host+":"+strings.Join(routes, ","))
			}
		}
	}
}

func (pe *passiveEngine) purgeAll() {
	if pe == nil {
		return
	}
	pe.mu.Lock()
	pe.signals = nil
	pe.seen = make(map[string]string)
	pe.seenOrder = nil
	pe.hosts = make(map[string]*hostAnomalyState)
	pe.mu.Unlock()
}

func (pe *passiveEngine) purgeHosts(hosts []string) {
	if pe == nil || len(hosts) == 0 {
		return
	}
	exact := make(map[string]bool, len(hosts))
	for _, h := range hosts {
		h = strings.ToLower(strings.TrimSpace(h))
		if h != "" {
			exact[h] = true
		}
	}
	if len(exact) == 0 {
		return
	}
	matches := func(candidate string) bool { return exact[strings.ToLower(candidate)] }
	pe.mu.Lock()
	kept := pe.signals[:0]
	for _, sig := range pe.signals {
		if !matches(sig.Host) {
			kept = append(kept, sig)
		}
	}
	pe.signals = kept
	keys := pe.seenOrder[:0]
	for _, key := range pe.seenOrder {
		if matches(pe.seen[key]) {
			delete(pe.seen, key)
		} else {
			keys = append(keys, key)
		}
	}
	pe.seenOrder = keys
	for k := range pe.hosts {
		if matches(k) {
			delete(pe.hosts, k)
		}
	}
	pe.mu.Unlock()
}

// PassiveSignals returns recent passive diagnostic signals filtered optionally by host list.
// A nil hosts slice returns all recent signals; a non-nil empty slice returns none.
func (t *Traffic) PassiveSignals(hosts []string, limit int) []PassiveSignal {
	if t == nil || t.passive == nil {
		return nil
	}
	if limit <= 0 {
		limit = 15
	}
	allow := map[string]bool{}
	for _, h := range hosts {
		h = strings.ToLower(strings.TrimSpace(h))
		if h != "" {
			allow[h] = true
		}
	}
	if hosts != nil && len(allow) == 0 {
		return nil
	}
	t.passive.mu.RLock()
	defer t.passive.mu.RUnlock()
	out := make([]PassiveSignal, 0, min(limit, len(t.passive.signals)))
	for i := len(t.passive.signals) - 1; i >= 0 && len(out) < limit; i-- {
		sig := t.passive.signals[i]
		if len(allow) > 0 && !allow[sig.Host] {
			continue
		}
		out = append(out, sig)
	}
	return out
}
