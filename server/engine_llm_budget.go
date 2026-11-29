package server

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/Alexander4731/Vestrail/db"
)

func (e *Engine) AdmitLLMAttempt(ctx context.Context, usage db.LLMUsage, reserve int64) error {
	if e == nil || e.m == nil || usage.TaskID == "" {
		return nil
	}
	task, exists := e.m.Task(usage.TaskID)
	if !exists {
		return fmt.Errorf("task %s is unavailable for LLM admission", usage.TaskID)
	}
	if err := e.globalBudgetConfig().err; err != nil {
		e.SetPlannerHealth(usage.TaskID, PlannerHealthWaitingBudget, "预算配置暂不可用", time.Time{}, 0)
		return fmt.Errorf("budget configuration unavailable: %w", err)
	}
	effective := e.resolveTaskBudgetConfig(task)
	limit := effective.TaskTokenBudget
	if e.m.pg == nil {
		if limit <= 0 {
			return nil
		}
		return errors.New("durable token budget requires a database")
	}
	if err := e.m.pg.ReserveLLMAttempt(ctx, usage, reserve, limit); err != nil {
		if errors.Is(err, db.ErrTokenBudgetExceeded) {
			settled, reserved := e.TaskTokenUsageSnapshot(usage.TaskID)
			e.onTaskTokenBudgetExhausted(task, usage.TaskID, settled, reserved, effective.TaskTokenBudget, effective.TaskTokenSrc)
			return fmt.Errorf("%w: %v", ErrTaskTokenBudgetExceeded, err)
		}
		e.SetPlannerHealth(usage.TaskID, PlannerHealthWaitingBudget, "用量账本暂不可用："+err.Error(), time.Time{}, 0)
		return fmt.Errorf("token budget ledger unavailable: %w", err)
	}
	return nil
}

func (e *Engine) OnLLMUsageRecorded(usage db.LLMUsage) {
	if e == nil || e.m == nil || usage.TaskID == "" {
		return
	}
	task, ok := e.m.Task(usage.TaskID)
	if !ok {
		return
	}
	effective := e.ResolveTaskBudget(task)
	if effective.TaskTokenBudget > 0 && effective.TaskFreshUsed >= effective.TaskTokenBudget {
		e.onTaskTokenBudgetExhausted(task, usage.TaskID, effective.TaskFreshUsed,
			effective.TaskReserved, effective.TaskTokenBudget, effective.TaskTokenSrc)
		return
	}
	if e.PlannerHealth(usage.TaskID).State == PlannerHealthWaitingBudget {
		lc := task.lifecycleSnapshot()
		if !lc.Paused && !lc.Queued && !isTerminalStatus(lc.Status) && !e.IsPaused(usage.TaskID) &&
			effective.UsageError == "" && (effective.TaskTokenBudget == 0 || effective.TaskFreshUsed+effective.TaskReserved < effective.TaskTokenBudget) {
			e.SetPlannerHealth(usage.TaskID, PlannerHealthReady, "", time.Time{}, 0)
			task.Notify()
		}
	}
}
