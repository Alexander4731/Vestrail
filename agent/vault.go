package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/Alexander4731/Vestrail/internal/privatefile"
	actool "github.com/Autumn-27/norma/tool"
)

// CredentialSession represents one recorded task-scoped authenticated identity/session
// for cross-role authorization verification (e.g., anonymous vs userA vs userB vs admin).
type CredentialSession struct {
	Host      string            `json:"host,omitempty"`
	Role      string            `json:"role"`
	Label     string            `json:"label,omitempty"`
	Headers   map[string]string `json:"headers,omitempty"`
	Cookies   string            `json:"cookies,omitempty"`
	Notes     string            `json:"notes,omitempty"`
	UpdatedAt string            `json:"updated_at"`
	ExpiresAt string            `json:"expires_at,omitempty"`
	Source    string            `json:"source,omitempty"`
	IntentID  int64             `json:"intent_id,omitempty"`
}

var vaultFileMu sync.Mutex

func (t *ToolSet) vaultPath() string {
	dir, err := t.taskStateDir()
	if err != nil {
		return ""
	}
	return filepath.Join(dir, "credentials.state")
}

func readVaultEntries(path string) ([]CredentialSession, error) {
	if path == "" {
		return nil, fmt.Errorf("当前任务缺少持久凭据工作区")
	}
	raw, err := privatefile.Read(path)
	if os.IsNotExist(err) {
		return migrateLegacyVault(path)
	}
	if err != nil {
		return nil, err
	}
	var items []CredentialSession
	if err := json.Unmarshal(raw, &items); err != nil {
		return nil, err
	}
	return items, nil
}

// Migrate only the previous task-local file. Never import a process-wide temp
// vault into another task. Validate and read back the encrypted copy first.
func migrateLegacyVault(path string) ([]CredentialSession, error) {
	taskID := filepath.Base(filepath.Dir(path))
	root := filepath.Dir(filepath.Dir(filepath.Dir(path)))
	legacy := filepath.Join(root, "task_"+taskID+"_session_vault.json")
	raw, err := os.ReadFile(legacy)
	if os.IsNotExist(err) {
		return []CredentialSession{}, nil
	}
	if err != nil {
		return nil, err
	}
	var items []CredentialSession
	if err := json.Unmarshal(raw, &items); err != nil {
		return nil, fmt.Errorf("旧凭据文件无效: %w", err)
	}
	if err := privatefile.Write(path, raw); err != nil {
		return nil, err
	}
	if _, err := privatefile.Read(path); err != nil {
		return nil, err
	}
	if err := os.Remove(legacy); err != nil {
		return nil, fmt.Errorf("凭据已迁移，但旧明文清理失败: %w", err)
	}
	return items, nil
}

func loadVaultEntries(path string) ([]CredentialSession, error) {
	vaultFileMu.Lock()
	defer vaultFileMu.Unlock()
	return readVaultEntries(path)
}

func saveVaultEntry(path string, entry CredentialSession) ([]CredentialSession, error) {
	vaultFileMu.Lock()
	defer vaultFileMu.Unlock()
	items, err := readVaultEntries(path)
	if err != nil {
		return nil, err
	}
	entry.Role = strings.TrimSpace(entry.Role)
	if strings.HasPrefix(entry.Role, "operator_host_") && strings.HasPrefix(entry.Source, "operator:") {
		// Upgrade old request-per-role entries in place, including already-full
		// vaults. Never remove explicit roles or sessions for another host/task.
		prefix, _, ok := strings.Cut(entry.Source[len("operator:"):], ":")
		if ok {
			kept := items[:0]
			for _, item := range items {
				request, sameTask := strings.CutPrefix(item.Source, "operator:"+prefix+":")
				operatorRole := item.Role == entry.Role || item.Role == "operator_"+request
				if sameTask && operatorRole && strings.EqualFold(item.Host, entry.Host) {
					continue
				}
				kept = append(kept, item)
			}
			items = kept
		}
	}
	entry.UpdatedAt = time.Now().Format(time.RFC3339)
	replaced := false
	for i := range items {
		if strings.EqualFold(items[i].Role, entry.Role) {
			items[i] = entry
			replaced = true
			break
		}
	}
	if !replaced {
		if len(items) >= 128 {
			return nil, fmt.Errorf("本任务凭据角色上限为 128")
		}
		items = append(items, entry)
	}
	data, err := json.MarshalIndent(items, "", "  ")
	if err != nil {
		return nil, err
	}
	return items, privatefile.Write(path, data)
}

func (t *ToolSet) recordCredentialTool() actool.CoreTool {
	return writeTool("record_credential",
		"登记或更新本任务某身份角色（如 anonymous / user_a / user_b / admin）的会话凭据（Cookie 或 Authorization 等请求头），供跨 Worker 复用与 auth_matrix_replay 越权矩阵对比。",
		obj(map[string]any{
			"role":    str("角色标识（如 user_a、user_b、admin、guest）"),
			"label":   str("可选账号说明（如 uid=1002 普通租户）"),
			"cookies": str("可选 Cookie 字符串（如 session=xyz; tenant=2）"),
			"headers": map[string]any{
				"type":        "object",
				"description": "可选自定义认证请求头键值映射（如 {\"Authorization\": \"Bearer ...\"}）",
			},
			"notes":      str("可选备注（如过期时间或获取来源）"),
			"expires_at": str("可选 RFC3339 过期时间；过期凭据不参与重放"),
			"source":     str("凭据来源或证据引用"),
		}, "role"),
		func(_ context.Context, raw json.RawMessage) (actool.Result, error) {
			var in CredentialSession
			if err := json.Unmarshal(raw, &in); err != nil {
				return actool.Errorf("参数解析失败: " + err.Error()), nil
			}
			if strings.TrimSpace(in.Role) == "" {
				return actool.Errorf("role 不能为空"), nil
			}
			if in.ExpiresAt != "" {
				if _, err := time.Parse(time.RFC3339, in.ExpiresAt); err != nil {
					return actool.Errorf("expires_at 必须是 RFC3339 时间"), nil
				}
			}
			in.IntentID = t.workerIntentID
			items, err := saveVaultEntry(t.vaultPath(), in)
			if err != nil {
				return actool.Errorf("保存会话凭据失败: " + err.Error()), nil
			}
			return jsonResult(map[string]any{
				"ok":          true,
				"saved_role":  in.Role,
				"total_roles": len(items),
			})
		})
}

func (t *ToolSet) listCredentialsTool() actool.CoreTool {
	return readTool("list_credentials",
		"列出本任务已登记的所有身份角色会话凭据摘要，供多角色权限边界与水平/垂直越权核验使用。",
		obj(map[string]any{}),
		func(_ context.Context, _ json.RawMessage) (actool.Result, error) {
			items, err := loadVaultEntries(t.vaultPath())
			if err != nil {
				return actool.Errorf("读取会话凭据失败: " + err.Error()), nil
			}
			if items == nil {
				items = []CredentialSession{}
			}
			for i := range items {
				for name := range items[i].Headers {
					items[i].Headers[name] = "[redacted]"
				}
				if items[i].Cookies != "" {
					items[i].Cookies = "[redacted]"
				}
			}
			return jsonResult(map[string]any{"credentials": items, "count": len(items)})
		})
}

// extractJSONKeys collects structural JSON key paths for Autorize-style response comparison.
func extractJSONKeys(raw []byte) []string {
	var v any
	if json.Unmarshal(raw, &v) != nil {
		return nil
	}
	seen := map[string]struct{}{}
	var walk func(prefix string, cur any, depth int)
	walk = func(prefix string, cur any, depth int) {
		if depth > 4 {
			return
		}
		switch x := cur.(type) {
		case map[string]any:
			for k, val := range x {
				p := k
				if prefix != "" {
					p = prefix + "." + k
				}
				seen[p] = struct{}{}
				walk(p, val, depth+1)
			}
		case []any:
			if len(x) > 0 {
				walk(prefix+"[]", x[0], depth+1)
			}
		}
	}
	walk("", v, 0)
	keys := make([]string, 0, len(seen))
	for k := range seen {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func jaccardSlice(a, b []string) float64 {
	if len(a) == 0 && len(b) == 0 {
		return 1.0
	}
	setA := make(map[string]struct{}, len(a))
	for _, x := range a {
		setA[x] = struct{}{}
	}
	inter := 0
	union := len(setA)
	for _, y := range b {
		if _, ok := setA[y]; ok {
			inter++
		} else {
			union++
		}
	}
	if union == 0 {
		return 1.0
	}
	return float64(inter) / float64(union)
}

func (t *ToolSet) authMatrixReplayTool(proxyAddrFn func() string) actool.CoreTool {
	return writeTool("auth_matrix_replay",
		"对同一目标 HTTP 接口按本任务已登记的多个身份角色（含 anonymous 未认证对照）自动重放请求，对比状态码、响应长度与 JSON 结构骨架相似度，辅助客观判定越权访问 (BAC/IDOR)。",
		obj(map[string]any{
			"method":        str("HTTP 方法，如 GET 或 POST（默认 GET）"),
			"url":           str("完整目标 URL"),
			"body":          str("可选请求正文"),
			"content_type":  str("可选 Content-Type（如 application/json）"),
			"baseline_role": str("基准高权限或资源归属者角色名（如 admin 或 user_a）"),
			"compare_roles": map[string]any{"type": "array", "items": map[string]any{"type": "string"}, "description": "待对比的低权限/跨租户角色名数组（如 [\"user_b\", \"anonymous\"]）"},
		}, "url", "baseline_role", "compare_roles"),
		func(ctx context.Context, raw json.RawMessage) (actool.Result, error) {
			var in struct {
				Method       string   `json:"method"`
				URL          string   `json:"url"`
				Body         string   `json:"body"`
				ContentType  string   `json:"content_type"`
				BaselineRole string   `json:"baseline_role"`
				CompareRoles []string `json:"compare_roles"`
			}
			if err := json.Unmarshal(raw, &in); err != nil {
				return actool.Errorf("参数解析失败: " + err.Error()), nil
			}
			if strings.TrimSpace(in.URL) == "" || len(in.CompareRoles) == 0 {
				return actool.Errorf("必须提供 url、baseline_role 和至少一个 compare_roles"), nil
			}
			if err := t.checkTargetURLAllowed(ctx, in.URL); err != nil {
				return actool.Errorf(err.Error()), nil
			}
			method := strings.ToUpper(strings.TrimSpace(in.Method))
			if method == "" {
				method = http.MethodGet
			}
			entries, err := loadVaultEntries(t.vaultPath())
			if err != nil {
				return actool.Errorf("读取凭据失败: " + err.Error()), nil
			}
			byRole := map[string]CredentialSession{}
			for _, e := range entries {
				byRole[strings.ToLower(e.Role)] = e
			}
			proxyAddr := ""
			if proxyAddrFn != nil {
				proxyAddr = proxyAddrFn()
			}
			client, err := t.newDiagHTTPClient(proxyAddr, 15*time.Second)
			if err != nil {
				return actool.Errorf(err.Error()), nil
			}
			defer client.CloseIdleConnections()

			doRole := func(role string) (int, []byte, []string, error) {
				req, err := http.NewRequestWithContext(ctx, method, in.URL, strings.NewReader(in.Body))
				if err != nil {
					return 0, nil, nil, err
				}
				if in.ContentType != "" {
					req.Header.Set("Content-Type", in.ContentType)
				}
				if cred, ok := byRole[strings.ToLower(strings.TrimSpace(role))]; ok {
					if cred.Host != "" && !strings.EqualFold(cred.Host, req.URL.Hostname()) {
						return 0, nil, nil, fmt.Errorf("角色 %q 的凭据不适用于此主机", role)
					}
					if cred.ExpiresAt != "" {
						expires, err := time.Parse(time.RFC3339, cred.ExpiresAt)
						if err != nil || !time.Now().Before(expires) {
							return 0, nil, nil, fmt.Errorf("角色 %q 的凭据已过期", role)
						}
					}
					for k, v := range cred.Headers {
						req.Header.Set(k, v)
					}
					if cred.Cookies != "" {
						req.Header.Set("Cookie", cred.Cookies)
					}
				} else if !strings.EqualFold(role, "anonymous") && !strings.EqualFold(role, "unauthenticated") {
					return 0, nil, nil, fmt.Errorf("未找到角色 %q 的已登记凭据（请先用 record_credential 登记，或使用 anonymous 表示未登录）", role)
				}
				resp, err := client.Do(req)
				if err != nil {
					return 0, nil, nil, err
				}
				defer resp.Body.Close()
				bodyBytes, err := io.ReadAll(io.LimitReader(resp.Body, 64*1024+1))
				if err != nil {
					return 0, nil, nil, err
				}
				if len(bodyBytes) > 64*1024 {
					return 0, nil, nil, fmt.Errorf("响应超过 64 KiB，不能把截断前缀用于身份对比")
				}
				return resp.StatusCode, bodyBytes, extractJSONKeys(bodyBytes), nil
			}

			baseStatus, baseBody, baseKeys, err := doRole(in.BaselineRole)
			if err != nil {
				return actool.Errorf("基准角色请求失败: " + err.Error()), nil
			}
			comparisons := make([]map[string]any, 0, len(in.CompareRoles))
			for _, r := range in.CompareRoles {
				st, b, keys, rErr := doRole(r)
				if rErr != nil {
					comparisons = append(comparisons, map[string]any{"role": r, "error": rErr.Error()})
					continue
				}
				keySim := jaccardSlice(baseKeys, keys)
				suspected := baseStatus >= 200 && baseStatus < 300 && st == baseStatus && len(baseBody) > 16 &&
					(len(baseKeys) > 0 && keySim >= 0.85 || absInt(len(baseBody)-len(b)) <= max(16, len(baseBody)/10))
				comparisons = append(comparisons, map[string]any{
					"role":                   r,
					"status":                 st,
					"body_len":               len(b),
					"json_key_similarity":    fmt.Sprintf("%.2f", keySim),
					"same_body_exact":        string(baseBody) == string(b),
					"access_control_suspect": suspected,
					"preview":                firstLine(string(b), 180),
				})
			}
			return jsonResult(map[string]any{
				"url": in.URL,
				"baseline": map[string]any{
					"role":         in.BaselineRole,
					"status":       baseStatus,
					"body_len":     len(baseBody),
					"json_keys":    len(baseKeys),
					"body_preview": firstLine(string(baseBody), 180),
				},
				"comparisons": comparisons,
				"note":        "access_control_suspect=true 仅代表结构相似度高，确认越权前请核实返回业务字段并非公开通用响应。",
			})
		})
}

func absInt(x int) int {
	if x < 0 {
		return -x
	}
	return x
}
