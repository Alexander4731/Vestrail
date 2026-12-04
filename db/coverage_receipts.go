package db

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/Alexander4731/Vestrail/kernel"
)

type BoundCoverageCheck struct {
	CoverageCheckSpec
	ID       int64 `json:"id"`
	PlanID   int64 `json:"plan_id"`
	Revision int   `json:"revision"`
}

// Version 2 requires an anonymous HSTS request to have no body or transfer
// encoding. Older observations remain auditable but cannot count as current.
const CurrentHSTSVerifierVersion = 2

func (s *ExplorationStore) CoverageChecksForIntent(ctx context.Context, ids []int64, current bool) ([]BoundCoverageCheck, error) {
	if len(ids) > MaxCoverageChecks {
		return nil, ErrCoverageInput
	}
	out := []BoundCoverageCheck{}
	if len(ids) == 0 {
		return out, nil
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	var taskID int64
	if err = tx.QueryRowContext(ctx, `SELECT id FROM tasks WHERE exploration_id=$1 AND deleted_at IS NULL`, s.expID).Scan(&taskID); err != nil {
		return nil, err
	}
	_, scope, err := coverageScopeTx(ctx, tx, taskID)
	if err != nil {
		return nil, err
	}
	rows, err := tx.QueryContext(ctx, `SELECT c.id,p.id,p.revision,c.target_ref,c.principal_ref,c.category,c.test_id,c.precondition_version,c.prerequisites
 FROM coverage_checks c JOIN coverage_plans p ON p.id=c.plan_id WHERE c.id=ANY($1) AND p.task_id=$2
 AND (NOT $3 OR p.id=(SELECT max(id) FROM coverage_plans WHERE task_id=$2) AND p.scope_revision=$4) ORDER BY c.id`, ids, taskID, current, scope)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var c BoundCoverageCheck
		if err = rows.Scan(&c.ID, &c.PlanID, &c.Revision, &c.TargetRef, &c.PrincipalRef, &c.Category, &c.TestID, &c.PreconditionVersion, &c.Prerequisites); err != nil {
			rows.Close()
			return nil, err
		}
		out = append(out, c)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return nil, err
	}
	if len(out) != len(ids) {
		return nil, fmt.Errorf("%w: 检查 ID 重复、不属于本任务或计划已变化", ErrCoverageConflict)
	}
	return out, tx.Commit()
}

// Called under the task -> intent locks, in the receipt settlement transaction.
func settleCoverageResultsTx(ctx context.Context, tx *sql.Tx, r kernel.RunReceipt, runSeq int) error {
	if len(r.CoverageCheckIDs) > MaxCoverageChecks {
		return ErrCoverageInput
	}
	results := map[int64]kernel.CoverageResult{}
	bound := map[int64]bool{}
	for _, id := range r.CoverageCheckIDs {
		if id <= 0 || bound[id] {
			return ErrCoverageInput
		}
		bound[id] = true
	}
	for _, v := range r.CoverageResults {
		if !bound[v.CheckID] || results[v.CheckID].CheckID != 0 {
			return ErrCoverageInput
		}
		results[v.CheckID] = v
	}
	for _, id := range r.CoverageCheckIDs {
		var spec CoverageCheckSpec
		err := tx.QueryRowContext(ctx, `SELECT c.target_ref,c.principal_ref,c.category,c.test_id,c.precondition_version,c.prerequisites FROM coverage_checks c JOIN coverage_plans p ON p.id=c.plan_id WHERE c.id=$1 AND p.task_id=$2`, id, r.TaskID).Scan(&spec.TargetRef, &spec.PrincipalRef, &spec.Category, &spec.TestID, &spec.PreconditionVersion, &spec.Prerequisites)
		if err != nil {
			return err
		}
		v, ok := results[id]
		if !ok {
			v = kernel.CoverageResult{CheckID: id, Outcome: "needs_review", Reason: "本次运行未提交该检查结果"}
			if r.DeliveryStatus == kernel.DeliveryPreconditionBlocked {
				v.Outcome = "blocked"
				v.Reason = "执行前提受阻：" + r.Summary
			}
		}
		if len(v.Reason) > 8192 || strings.TrimSpace(v.Reason) == "" {
			return ErrCoverageInput
		}
		state, authority := "needs_review", "agent_reported"
		switch v.Outcome {
		case "reported_no_issue", "finding", "needs_review":
		case "blocked":
			state = "blocked"
		default:
			return ErrCoverageInput
		}
		var payload []byte
		var version any
		if v.EvidenceNodeID > 0 {
			var revision int64
			if err = tx.QueryRowContext(ctx, `SELECT n.payload,n.content_version FROM exploration_nodes n JOIN tasks t ON t.exploration_id=n.exploration_id WHERE t.id=$1 AND n.id=$2 AND n.kind IN ('fact','finding') AND octet_length(n.payload::text)<=131072 FOR SHARE OF n`, r.TaskID, v.EvidenceNodeID).Scan(&payload, &revision); err != nil {
				return err
			}
			version = revision
		}
		var observation any
		if o := v.Observation; o != nil {
			if o.Verifier != "https-hsts" || o.Version != CurrentHSTSVerifierVersion || spec.TestID != "https-hsts-v1" || spec.PreconditionVersion != 1 || o.Target != spec.TargetRef || o.Principal != spec.PrincipalRef || v.EvidenceNodeID <= 0 {
				return ErrCoverageInput
			}
			receipt, _, err := CoverageExecutionReceiptTx(ctx, tx, r.TaskID, r.IntentID, v.RunID, o.ReceiptID)
			if err != nil {
				return err
			}
			if receipt.Version != o.ReceiptVersion || !receipt.Complete || receipt.State != "succeeded" {
				return ErrCoverageConflict
			}
			if o.Outcome != "finding" && o.Outcome != "reported_no_issue" {
				return ErrCoverageInput
			}
			v.Outcome, v.Reason = o.Outcome, o.Reason
			state = "observed_no_issue"
			if v.Outcome == "finding" {
				state = "finding"
			}
			authority = "machine_observed"
			b, _ := json.Marshal(o)
			observation = string(b)
		}
		key := fmt.Sprintf("intent:%d:run:%d:result", r.IntentID, runSeq)
		raw, _ := json.Marshal(v)
		digest := fmt.Sprintf("%x", sha256.Sum256(raw))
		_, err = tx.ExecContext(ctx, `INSERT INTO coverage_attempts(check_id,request_key,request_digest,actor,authority,state,reported_outcome,reason,evidence_node_id,evidence_revision,evidence_snapshot,observation_ref)
 VALUES($1,$2,$3,$4,$5,$6,$7,$8,NULLIF($9,0),$10,$11,$12)`, id, key, digest, fmt.Sprintf("intent:%d", r.IntentID), authority, state, v.Outcome, v.Reason, v.EvidenceNodeID, version, payload, observation)
		if err != nil {
			return err
		}
	}
	return nil
}

// Reuse the same executor identity checks as finding verification, without a
// finding edge: a negative check is bound to its task, intent and prompt trace.
func CoverageExecutionReceiptTx(ctx context.Context, tx *sql.Tx, taskID, intentID int64, runID string, receiptID int64) (*VerificationReceipt, json.RawMessage, error) {
	v := &VerificationReceipt{}
	var output string
	var input json.RawMessage
	err := tx.QueryRowContext(ctx, `SELECT er.approval_id,er.version,er.task_id,er.intent_id,er.run_id,er.tool_use_id,er.input_digest,er.state,
 CASE WHEN octet_length(er.output)<=1048576 THEN er.output ELSE '' END,
 NOT er.output_truncated AND octet_length(er.output) BETWEEN 1 AND 1048576 AND COALESCE((er.process->>'output_complete')::boolean,false),ip.tool_input
 FROM tool_execution_receipts er JOIN intercept_pending ip ON ip.id=er.approval_id
 WHERE er.approval_id=$1 AND er.task_id=$2::text AND er.intent_id=$3 AND er.run_id=$4 AND er.tool_name='traffic_get'
 AND `+executionReceiptIdentitySQL+` FOR SHARE OF er,ip`, receiptID, fmt.Sprint(taskID), intentID, runID).Scan(&v.ID, &v.Version, &v.TaskID, &v.IntentID, &v.RunID, &v.ToolUseID, &v.InputDigest, &v.State, &output, &v.Complete, &input)
	if err != nil {
		return nil, nil, err
	}
	v.OutputSHA256 = fmt.Sprintf("%x", sha256.Sum256([]byte(output)))
	return v, input, nil
}
