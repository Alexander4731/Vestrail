package server

import (
	"context"
	"errors"
	"log"
	"time"

	"github.com/Alexander4731/Vestrail/agent"
	"github.com/Alexander4731/Vestrail/db"
	"github.com/Alexander4731/Vestrail/intercept"
	"github.com/Alexander4731/Vestrail/kernel"
	"github.com/Autumn-27/norma/harness"
)

// Keep completion in the planner's owned lifecycle. Existing workers get one
// bounded opportunity to deliver evidence before the execution context closes.
func (e *Engine) settleGoalWorkers(ctx context.Context, t *Task) {
	deadline := time.Now().Add(settleDrainGrace)
	for {
		active := false
		e.workerSettle.Range(func(_, value any) bool {
			worker := value.(workerSettleEntry)
			if worker.taskID == t.ID {
				active = true
				if worker.request != nil {
					worker.request(harness.ReasonHookStopped)
				}
			}
			return true
		})
		if !active || time.Now().After(deadline) || sleepCtx(ctx, 100*time.Millisecond) {
			return
		}
	}
}

func (e *Engine) pauseForInput(t *Task, reason string) {
	if t != nil {
		t.setPauseReason(reason)
		e.SetPlannerHealth(t.ID, PlannerHealthWaitingInput, reason, time.Time{}, 0)
	}
	e.Pause(t.ID, agent.AbortPausedByOrchestrator)
	if err := e.m.SetTaskPaused(t.ID, true, reason); err != nil {
		log.Printf("[planner] task %s 暂停保存失败: %v", t.ID, err)
	}
	e.emitActivity(t, db.Activity{Worker: "system", Kind: "text", Summary: reason})
}

// Keep the worker admission and its result until PostgreSQL acknowledges it.
// Shutdown gets one bounded final write; it never starts another Execute.
func settleIntent(ctx context.Context, store *db.ExplorationStore, id int64, state, reason string, receipts ...kernel.RunReceipt) error {
	finish := intercept.BeginPhase(ctx, "settling")
	defer finish()
	for {
		writeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		err := store.SettleIntent(writeCtx, id, state, reason, receipts...)
		cancel()
		if err == nil || errors.Is(err, db.ErrIntentStateConflict) {
			return err
		}
		log.Printf("[settlement] intent %d state=%s 等待状态提交: %v", id, state, err)
		if ctx.Err() != nil || sleepCtx(ctx, time.Second) {
			return err
		}
	}
}
