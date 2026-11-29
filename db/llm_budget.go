package db

import (
	"context"
	"errors"
	"fmt"
)

var ErrTokenBudgetExceeded = errors.New("task token budget exceeded")

const taskBudgetTotalsSQL = `SELECT
 COALESCE(SUM(GREATEST(0,input_tokens-LEAST(input_tokens,GREATEST(0,cache_read)))
   + GREATEST(0,output_tokens) + budget_estimated),0),
 COALESCE(SUM(budget_reserved),0), COALESCE(SUM(budget_estimated),0)
 FROM llm_usage WHERE task_id=$1`

// TaskTokenBudgetUsage keeps provider-reported usage and unknown-usage estimates
// distinct while charging both to the execution budget. Reservations survive a
// process restart until the corresponding attempt is reconciled.
func (d *DB) TaskTokenBudgetUsage(taskID string) (settled, reserved, estimated int64, err error) {
	err = d.QueryRow(taskBudgetTotalsSQL, taskID).Scan(&settled, &reserved, &estimated)
	return
}

// ReserveLLMAttempt serializes admission for one task across goroutines and
// processes. The existing usage row is also the durable reservation receipt.
func (d *DB) ReserveLLMAttempt(ctx context.Context, usage LLMUsage, reserve, limit int64) error {
	if usage.TaskID == "" {
		return nil
	}
	if usage.CallID == "" || usage.AttemptID <= 0 || reserve <= 0 {
		return errors.New("invalid LLM attempt reservation")
	}
	tx, err := d.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtextextended('llm-budget:' || $1,0))`, usage.TaskID); err != nil {
		return err
	}
	var existing bool
	if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM llm_usage WHERE call_id=$1 AND attempt_id=$2)`, usage.CallID, usage.AttemptID).Scan(&existing); err != nil {
		return err
	}
	if existing {
		return errors.New("LLM attempt was already admitted; use a new attempt ID before sending again")
	}
	var settled, reserved, estimated int64
	if err = tx.QueryRowContext(ctx, taskBudgetTotalsSQL, usage.TaskID).Scan(&settled, &reserved, &estimated); err != nil {
		return err
	}
	if limit > 0 && (settled >= limit || reserve > limit-settled-reserved) {
		return fmt.Errorf("%w: used=%d reserved=%d requested=%d limit=%d", ErrTokenBudgetExceeded, settled, reserved, reserve, limit)
	}
	result, err := tx.ExecContext(ctx, `INSERT INTO llm_usage
 (task_id,exploration_id,worker,model,profile_name,call_id,attempt_id,intent_id,purpose,session_id,status,budget_reserved,budget_state)
 SELECT id::text,exploration_id,NULLIF($2,''),NULLIF($3,''),NULLIF($4,''),$5,$6,NULLIF($7,0),NULLIF($8,''),NULLIF($9,''),'inflight',$10,'reserved'
 FROM tasks WHERE id::text=$1`, usage.TaskID, usage.Worker, usage.Model, usage.ProfileName,
		usage.CallID, usage.AttemptID, usage.IntentID, usage.Purpose, usage.SessionID, reserve)
	if err != nil {
		return err
	}
	count, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if count != 1 {
		return errors.New("task no longer exists")
	}
	return tx.Commit()
}
