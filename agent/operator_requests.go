package agent

import (
	"context"
	"encoding/json"

	"github.com/Alexander4731/Vestrail/db"
	actool "github.com/Autumn-27/norma/tool"
)

type operatorRequesterKey struct{}
type OperatorRequester func(context.Context, db.OperatorRequest) (*db.OperatorRequest, error)

func WithOperatorRequester(ctx context.Context, request OperatorRequester) context.Context {
	return context.WithValue(ctx, operatorRequesterKey{}, request)
}

func (t *ToolSet) askOperatorTool() actool.CoreTool {
	return writeTool("ask_operator", "遇到缺账号、代理、网络或环境阻塞时向操作员提出结构化求助。只写问题和字段名，禁止在 title/detail 中填写密码、Cookie 或 Token。blocking_intent 仅暂停当前意图，blocking_task 暂停全任务，advisory 不阻塞。",
		obj(map[string]any{
			"category": str("network_unreachable / auth_required / proxy_or_vpn / scope_confirm / env_missing / other"),
			"severity": str("blocking_intent / blocking_task / advisory"),
			"scope":    str("问题关联的主机名或环境组件，用于去重，不含凭据"),
			"title":    str("简短问题标题"), "detail": str("具体缺少什么以及恢复条件，不含敏感信息"),
			"required_fields": map[string]any{"type": "array", "maxItems": 16, "items": obj(map[string]any{
				"name": str("字段名；可自动配置 username、password、cookie、token、proxy；其他值保存为加密配置引用"), "label": str("显示名"), "type": str("text / password / cookie / token / url"), "required": map[string]any{"type": "boolean"},
			}, "name", "label", "type", "required")},
		}, "category", "severity", "title", "detail"), func(ctx context.Context, raw json.RawMessage) (actool.Result, error) {
			var in db.OperatorRequest
			if err := json.Unmarshal(raw, &in); err != nil {
				return actool.Errorf("求助参数无效"), nil
			}
			request, ok := ctx.Value(operatorRequesterKey{}).(OperatorRequester)
			if !ok {
				return actool.Errorf("当前会话未接入操作员求助通道"), nil
			}
			if t.workerIntentID > 0 {
				id := t.workerIntentID
				in.IntentID = &id
			}
			r, err := request(ctx, in)
			if err != nil {
				return actool.Errorf(err.Error()), nil
			}
			return jsonResult(map[string]any{"request_id": r.ID, "status": r.Status, "severity": r.Severity})
		})
}
