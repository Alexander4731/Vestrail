package agent

import (
	"context"
	"encoding/json"
	"strconv"

	"github.com/Alexander4731/Vestrail/db"
	actool "github.com/Autumn-27/norma/tool"
)

func (t *ToolSet) listCoverageChecks() actool.CoreTool {
	return t.readExpTool("list_coverage_checks", "读取声明的测试检查计划、结果与缺口。资产触达率不代表测试完成；自报结果不会变成机器已观察。", obj(map[string]any{"after": str("可选，上一页 next_after")}), func(ctx context.Context, in json.RawMessage) (actool.Result, error) {
		var args struct {
			After string `json:"after"`
		}
		if err := json.Unmarshal(in, &args); err != nil {
			return actool.Errorf(err.Error()), nil
		}
		var after int64
		if args.After != "" {
			var err error
			after, err = strconv.ParseInt(args.After, 10, 64)
			if err != nil || after <= 0 {
				return actool.Errorf("invalid cursor"), nil
			}
		}
		out, err := t.ts.TaskCoverageLedger(ctx, after)
		if err != nil {
			return actool.Errorf(err.Error()), nil
		}
		return jsonResult(out)
	})
}

func (t *ToolSet) createCoveragePlan() actool.CoreTool {
	return t.writeExpTool("create_coverage_plan", "为当前任务创建或修订测试覆盖检查计划（入口 × 身份 × 类别 × 测试项）。范围变更(scope_stale=true)后可传入 previous_plan_id 生成新版本。", obj(map[string]any{
		"request_key":      str("本次计划提交的幂等唯一键"),
		"previous_plan_id": intp("可选：上一版计划 ID（首次创建填 0 或省略；修订已有计划必填当前最新 plan.id）"),
		"checks": map[string]any{
			"type":        "array",
			"description": "检查项列表（1~1000 项）",
			"minItems":    1,
			"maxItems":    db.MaxCoverageChecks,
			"items": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"target_ref":           str("目标入口或接口标识，如 POST /api/orders"),
					"principal_ref":        str("身份/权限角色，如 anonymous / user_a / admin"),
					"category":             str("检查类别，如 access-control / injection / business-logic"),
					"test_id":              str("该类别下的稳定检查子项 ID，如 bola-order-read"),
					"precondition_version": intp("前置条件版本，默认 1（>=0）"),
					"prerequisites":        str("可选：执行该检查所需前置说明"),
				},
				"required": []string{"target_ref", "principal_ref", "category", "test_id"},
			},
		},
	}, "request_key", "checks"), func(ctx context.Context, in json.RawMessage) (actool.Result, error) {
		var args struct {
			RequestKey     string                 `json:"request_key"`
			PreviousPlanID int64                  `json:"previous_plan_id"`
			Checks         []db.CoverageCheckSpec `json:"checks"`
		}
		if err := json.Unmarshal(in, &args); err != nil {
			return actool.Errorf("create_coverage_plan 参数解析失败: " + err.Error()), nil
		}
		for i := range args.Checks {
			if args.Checks[i].PreconditionVersion == 0 {
				args.Checks[i].PreconditionVersion = 1
			}
		}
		plan, err := t.ts.CreateTaskCoveragePlan(ctx, "agent:"+t.worker, db.CoveragePlanInput{
			RequestKey:     args.RequestKey,
			PreviousPlanID: args.PreviousPlanID,
			Checks:         args.Checks,
		})
		if err != nil {
			return actool.Errorf(err.Error()), nil
		}
		return jsonResult(map[string]any{"created": true, "plan": plan})
	})
}

func (t *ToolSet) recordCoverageCheck() actool.CoreTool {
	return t.writeExpTool("record_coverage_check", "记录本任务检查项的观察或阻塞原因，保留缺口。reported_no_issue 仅为自报未发现，不能据此宣称目标安全或测试已完成。", obj(map[string]any{
		"check_id": str("当前计划中的检查 ID"), "request_key": str("本次尝试的稳定唯一键；重试沿用"),
		"outcome": map[string]any{"type": "string", "enum": []string{"reported_no_issue", "finding", "blocked", "needs_review"}},
		"reason":  str("实际执行、观察、前提状态或阻塞原因"), "evidence_node_id": str("可选，本任务事实或发现节点 ID"),
	}, "check_id", "request_key", "outcome", "reason"), func(ctx context.Context, in json.RawMessage) (actool.Result, error) {
		var args struct {
			CheckID    json.RawMessage `json:"check_id"`
			RequestKey string          `json:"request_key"`
			Outcome    string          `json:"outcome"`
			Reason     string          `json:"reason"`
			EvidenceID json.RawMessage `json:"evidence_node_id"`
		}
		if err := json.Unmarshal(in, &args); err != nil {
			return actool.Errorf(err.Error()), nil
		}
		if pid(args.CheckID) <= 0 || len(args.EvidenceID) > 0 && string(args.EvidenceID) != "null" && pid(args.EvidenceID) <= 0 {
			return actool.Errorf("invalid check/evidence id"), nil
		}
		err := t.ts.RecordCheckReport(ctx, pid(args.CheckID), "agent:"+t.worker, db.CoverageAttemptInput{RequestKey: args.RequestKey, Outcome: args.Outcome, Reason: args.Reason, EvidenceNodeID: pid(args.EvidenceID)})
		if err != nil {
			return actool.Errorf(err.Error()), nil
		}
		return jsonResult(map[string]any{"recorded": true, "authority": "agent_reported"})
	})
}
