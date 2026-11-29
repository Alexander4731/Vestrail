package agent

import (
	"context"
	"encoding/json"
	"strings"

	actool "github.com/Autumn-27/norma/tool"
)

type playbookCard struct {
	Category            string   `json:"category"`
	VulnClasses         []string `json:"-"`
	VerificationGates   []string `json:"verification_gates"`
	FalsePositiveGuards []string `json:"false_positive_guards"`
	RecommendedTools    []string `json:"recommended_tools"`
}

var builtinPlaybooks = map[string]playbookCard{
	"access_control": {
		Category:    "access_control",
		VulnClasses: []string{"access_control", "broken_access_control", "idor", "bac", "bola", "bfla", "authorization", "privilege_escalation", "越权", "访问控制"},
		VerificationGates: []string{
			"必须至少准备两组真实身份或会话（如归属者 user_a 与非归属者 user_b / anonymous），通过 record_credential 登记。",
			"核验同一对象 ID 或管理接口在不同角色下的实际业务数据差异，而非仅比较 HTTP 200 状态码。",
			"对写/改/删类接口，优先用无损只读字段或自建测试资源验证跨租户边界。",
		},
		FalsePositiveGuards: []string{
			"公开目录、通用配置、前端静态路由壳返回 200 不构成越权。",
			"Soft-404 统一返回 `{code:403, msg:...}` 但 HTTP 状态码为 200 时，必须检查响应体业务码而非 HTTP 状态码。",
		},
		RecommendedTools: []string{"record_credential", "list_credentials", "auth_matrix_replay", "traffic_search"},
	},
	"injection_diff": {
		Category:    "injection_diff",
		VulnClasses: []string{"injection_diff", "sqli", "sql_injection", "nosql_injection", "command_injection", "os_command_injection", "ssti", "template_injection", "ldap_injection", "xpath_injection", "sql注入", "命令注入", "模板注入"},
		VerificationGates: []string{
			"报错回显类：必须提取到明确的后端解析器/数据库语法异常与可控输入边界。",
			"布尔盲态类：必须使用 http_diff_verify(mode=boolean_pair) 做 ABBA/BAAB 平衡采样，确认 self_similarity >= 0.92 且 cross_similarity 显著分离。",
			"时间延迟类：必须使用 http_diff_verify(mode=time_ladder) 做至少三阶三轮重复采样并校正基线漂移；拟合通过仍只是线索，必须独立复测并证明可控输入与服务端行为的关联。",
		},
		FalsePositiveGuards: []string{
			"严禁把单次网络抖动、连接池排队或 WAF 504 超时判定为时间盲注。",
			"严禁把页面内动态时间戳、CSRF Token 变化导致的字节长度波动判定为布尔盲注。",
		},
		RecommendedTools: []string{"http_diff_verify", "traffic_get"},
	},
	"ssrf_oast": {
		Category:    "ssrf_oast",
		VulnClasses: []string{"ssrf_oast", "ssrf", "server_side_request_forgery", "服务端请求伪造", "服务器端请求伪造"},
		VerificationGates: []string{
			"有回显类：需证明服务端代发请求并返回了非公开响应特征或协议解析差异。",
			"无回显类：调用 oast_generate 生成唯一回调标识，通过 oast_poll 或回调日志确认收到来自目标出口 IP 的 DNS/HTTP 交互。",
		},
		FalsePositiveGuards: []string{
			"仅前端浏览器或客户端自身加载外链图片/预览（源 IP 为测试机而非目标服务器）不属于服务端 SSRF。",
			"参数名叫 url/redirect/callback 但服务端仅做字符串拼接跳转 (302 Location) 而未在后端发起请求的不属于 SSRF。",
		},
		RecommendedTools: []string{"oast_generate", "oast_poll", "traffic_get"},
	},
	"auth_session": {
		Category:    "auth_session",
		VulnClasses: []string{"auth_session", "authentication", "broken_authentication", "authentication_bypass", "auth_bypass", "jwt", "session_fixation", "session_hijacking", "password_reset", "认证绕过", "身份认证", "会话固定"},
		VerificationGates: []string{
			"核验认证绕过、密码重置凭证可预测、JWT 签名未校验或会话固定时，必须实际用伪造/未授权凭证访问受保护资源并取得私有业务数据。",
		},
		FalsePositiveGuards: []string{
			"严禁仅凭版本号、外部 CVE 列表或前端路由未隐藏就上报认证绕过。",
		},
		RecommendedTools: []string{"record_credential", "auth_matrix_replay", "http_diff_verify"},
	},
}

func (t *ToolSet) tacticalPlaybookTool() actool.CoreTool {
	return readTool("tactical_playbook",
		"按类别查询验证门槛与防误报守则；include_verified 可按需返回本任务及直接关联任务的有效验证记录引用，不继承漏洞结论。",
		obj(map[string]any{
			"category":         str("测试方法论类别：access_control | injection_diff | ssrf_oast | auth_session（留空列出全部）"),
			"include_verified": map[string]any{"type": "boolean", "description": "附上当前任务与直接关联任务的已验证经验引用"},
		}),
		func(ctx context.Context, raw json.RawMessage) (actool.Result, error) {
			var in struct {
				Category        string `json:"category"`
				IncludeVerified bool   `json:"include_verified"`
			}
			if err := json.Unmarshal(raw, &in); err != nil {
				return actool.Errorf(err.Error()), nil
			}
			cat := strings.ToLower(strings.TrimSpace(in.Category))
			if cat != "" {
				if _, ok := builtinPlaybooks[cat]; !ok {
					return jsonResult(map[string]any{
						"available_categories": []string{"access_control", "injection_diff", "ssrf_oast", "auth_session"},
					})
				}
			}
			if in.IncludeVerified {
				if t.ts == nil {
					return actool.Errorf("当前工具缺少任务上下文"), nil
				}
				methods, err := t.ts.VerifiedMethods(ctx, builtinPlaybooks[cat].VulnClasses...)
				if err != nil {
					return actool.Errorf("读取验证经验失败: " + err.Error()), nil
				}
				out := map[string]any{
					"verified_methods": methods,
					"note":             "引用只覆盖本任务及直接关联任务的当前有效证明；新目标必须重新确认身份、前置条件和证据，不自动继承验证结论。",
				}
				if cat != "" {
					out["playbook"] = builtinPlaybooks[cat]
				} else {
					out["playbooks"] = builtinPlaybooks
				}
				return jsonResult(out)
			}
			if cat == "" {
				return jsonResult(map[string]any{"playbooks": builtinPlaybooks})
			}
			return jsonResult(builtinPlaybooks[cat])
		})
}
