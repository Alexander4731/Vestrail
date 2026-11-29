package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/Alexander4731/Vestrail/db"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Alexander4731/Vestrail/guard"
	"github.com/Alexander4731/Vestrail/kernel"
	"github.com/Autumn-27/norma/harness"
	"github.com/Autumn-27/norma/llm"
)

func TestAtomicPreToolUseReservationAndRollback(t *testing.T) {
	fg := newWorkerFailureGuardWithBudget(nil, 4)
	var settled atomic.Int32
	fg.setSettlementRequester(func(code kernel.TerminationCode) {
		if code == kernel.TermBudgetRun {
			settled.Add(1)
		}
	})
	hooks := steerHooks{
		failures: fg,
	}

	// Fire 20 concurrent PreToolUse calls against maxProbeTools=4:
	// exactly 4 must pass and 16 must be blocked (no race overshoot).
	var wg sync.WaitGroup
	var admitted atomic.Int32
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			blocked, _, _ := hooks.PreToolUse(context.Background(), "Bash", []byte(`{"command":"id"}`))
			if !blocked {
				admitted.Add(1)
			}
		}(i)
	}
	wg.Wait()
	if got := admitted.Load(); got != 4 {
		t.Fatalf("expected exactly 4 admitted concurrent probe calls under cap=4, got %d", got)
	}
	if settled.Load() == 0 {
		t.Fatal("expected settlement request when tool cap hit")
	}

	// Verify rollback returns the slot when inner hook blocks the tool call.
	fg2 := newWorkerFailureGuardWithBudget(nil, 1)
	blockingInner := blockingHookStub{}
	hooks2 := steerHooks{inner: blockingInner, failures: fg2}
	blocked, _, _ := hooks2.PreToolUse(context.Background(), "Bash", []byte(`{"command":"blocked"}`))
	if !blocked {
		t.Fatal("expected inner hook to block")
	}
	// Slot must have been rolled back so a subsequent unblocked call succeeds!
	hooks3 := steerHooks{failures: fg2}
	blocked2, reason, _ := hooks3.PreToolUse(context.Background(), "Bash", []byte(`{"command":"allowed"}`))
	if blocked2 {
		t.Fatalf("expected slot to be rolled back after inner block, got blocked: %s", reason)
	}
}

type blockingHookStub struct{}

func (blockingHookStub) PreToolUse(_ context.Context, _ string, _ []byte) (bool, string, []byte) {
	return true, "blocked by inner policy", nil
}
func (blockingHookStub) PostToolUse(_ context.Context, _ string, _, _ []byte, _ bool) {}
func (blockingHookStub) Stop(_ context.Context, _ []llm.Message) (bool, []string, string) {
	return false, nil, ""
}

func TestLeaseExtensionOnNetGainAndHotToolBudgetIncrease(t *testing.T) {
	var dynamicCap atomic.Int32
	dynamicCap.Store(4)
	fg := newWorkerFailureGuardWithBudget(nil, 4)
	fg.setMaxProbeToolsResolver(func() (int, string) {
		return int(dynamicCap.Load()), "intent"
	})

	// Spend 4 probe calls and record 1 meaningful write (net gain -> +50% lease = 6).
	for i := 0; i < 4; i++ {
		blocked, _, _ := fg.reserveBefore("Bash", []byte(`{"command":"ls"}`))
		if blocked {
			t.Fatalf("call %d unexpectedly blocked", i+1)
		}
	}
	fg.after("record_fact", []byte(`{}`), false, []byte(`"fact recorded: 1"`))

	// Calls 5 and 6 should pass via +50% lease extension (4 + 2 = 6).
	for i := 5; i <= 6; i++ {
		blocked, reason, _ := fg.reserveBefore("Bash", []byte(`{"command":"ls"}`))
		if blocked {
			t.Fatalf("expected lease-extended call %d to pass, got blocked: %s", i, reason)
		}
	}
	// Call 7 hits the extended cap (6).
	if blocked, _, _ := fg.reserveBefore("Bash", []byte(`{"command":"ls"}`)); !blocked {
		t.Fatal("expected call 7 to hit extended cap 6")
	}
	lim, used, src := fg.budgetHitInfo()
	if lim != 6 || used != 6 || src != "intent" {
		t.Fatalf("unexpected budgetHitInfo: lim=%d used=%d src=%s", lim, used, src)
	}

	// Operator hot-updates cap to 0 (unlimited) mid-run -> Call 8 immediately passes!
	dynamicCap.Store(0)
	if blocked, reason, _ := fg.reserveBefore("Bash", []byte(`{"command":"ls"}`)); blocked {
		t.Fatalf("expected call after hot-reload to 0 (unlimited) to pass, got: %s", reason)
	}
}

func TestTaskTokenLedgerAtomicAdmissionReconciliationAndPauseSafety(t *testing.T) {
	dsn, _, err := db.DSN()
	if err != nil {
		t.Skip("test postgres not configured")
	}
	pg, err := db.Open(dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { pg.Close() })
	if err := pg.EnsureLLMUsageTable(); err != nil {
		t.Fatal(err)
	}
	row, err := pg.CreateTask("budget regression", "local fixture", nil, 0, 300)
	if err != nil {
		t.Fatal(err)
	}
	taskID := strconv.FormatInt(row.ID, 10)
	t.Cleanup(func() { pg.DeleteTask(row.ID) })
	m := &Manager{pg: pg, tasks: map[string]*Task{}}
	e := NewEngine(m)
	cap1000 := int64(1000)
	task := &Task{
		ID:              taskID,
		Goal:            "verify budget",
		Guard:           guard.New(),
		notify:          make(chan struct{}, 1),
		BudgetOverrides: kernel.TaskBudgetOverrides{TaskTokenBudget: &cap1000},
	}
	m.tasks[taskID] = task

	var workerSettled atomic.Bool
	e.workerSettle.Store(int64(99), workerSettleEntry{
		taskID: taskID,
		request: func(r harness.TerminalReason) {
			if r == harness.ReasonTokenBudget {
				workerSettled.Store(true)
			}
		},
	})

	// Fire 10 concurrent LLM requests (each reserves >= 256 tokens) against budget=1000:
	// at most 3 (3*256=768 <= 1000, 4*256=1024 > 1000) can be admitted simultaneously!
	var wg sync.WaitGroup
	var admitted atomic.Int32
	var admittedRows []db.LLMUsage
	var rowsMu sync.Mutex
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func(index int) {
			defer wg.Done()
			usage := db.LLMUsage{TaskID: taskID, CallID: fmt.Sprintf("budget-%s-%d", taskID, index), AttemptID: 1}
			err := e.AdmitLLMAttempt(context.Background(), usage, 256)
			if err == nil {
				admitted.Add(1)
				rowsMu.Lock()
				admittedRows = append(admittedRows, usage)
				rowsMu.Unlock()
			} else if !errors.Is(err, ErrTaskTokenBudgetExceeded) {
				t.Errorf("unexpected error: %v", err)
			}
		}(i)
	}
	wg.Wait()
	if got := admitted.Load(); got != 3 {
		t.Fatalf("expected 3 concurrent reservations admitted under 1000 budget (256 each), got %d", got)
	}
	if ph := e.PlannerHealth(taskID); ph.State != PlannerHealthWaitingBudget {
		t.Fatalf("expected PlannerHealthWaitingBudget, got %s", ph.State)
	}
	if !workerSettled.Load() {
		t.Fatal("expected in-flight worker to receive graceful ReasonTokenBudget settlement request")
	}
	if task.lifecycleSnapshot().Paused {
		t.Fatal("token budget exhaustion must NEVER set task.Paused=true")
	}

	// Settlement calls obey the same cap; local receipts do not require an LLM.
	settlement := db.LLMUsage{TaskID: taskID, CallID: "settlement-" + taskID, AttemptID: 1, Purpose: "settlement"}
	if err := e.AdmitLLMAttempt(context.Background(), settlement, 256); !errors.Is(err, ErrTaskTokenBudgetExceeded) {
		t.Fatalf("settlement bypassed cap: %v", err)
	}
	// Missing usage retains an estimate. A duplicate and a later real report are idempotent.
	unknown := admittedRows[0]
	if err := pg.InsertLLMUsage(&unknown); err != nil {
		t.Fatal(err)
	}
	if err := pg.InsertLLMUsage(&unknown); err != nil {
		t.Fatal(err)
	}
	used, reserved, estimated, err := pg.TaskTokenBudgetUsage(taskID)
	if err != nil || used != 256 || reserved != 512 || estimated != 256 {
		t.Fatalf("unknown usage: %d %d %d %v", used, reserved, estimated, err)
	}
	for _, usage := range admittedRows {
		usage.InputTokens, usage.CacheRead, usage.OutputTokens, usage.CacheWrite = 1000, 800, 100, 50
		if err := pg.InsertLLMUsage(&usage); err != nil {
			t.Fatal(err)
		}
		if err := pg.InsertLLMUsage(&usage); err != nil {
			t.Fatal(err)
		}
	}
	settled, reserved := e.TaskTokenUsageSnapshot(taskID)
	if settled != 900 || reserved != 0 {
		t.Fatalf("expected fresh=900 and reserved=0, got %d %d", settled, reserved)
	}
	restarted := NewEngine(m)
	if used, held := restarted.TaskTokenUsageSnapshot(taskID); used != 900 || held != 0 {
		t.Fatalf("restart lost ledger: %d %d", used, held)
	}

	// User explicitly pauses task, then raises budget -> MUST NOT auto-unpause or notify!
	task.updateLifecycle(func(s *taskLifecycleState) { s.Paused = true })
	e.paused.Store(taskID, true)
	select {
	case <-task.notify:
	default:
	}
	var patch TaskBudgetPatch
	if err := json.Unmarshal([]byte(`{"task_token_budget":5000,"worker_max_tool_calls":null}`), &patch); err != nil {
		t.Fatalf("unmarshal patch: %v", err)
	}
	task.SetBudgetOverrides(applyBudgetPatch(task.BudgetOverridesSnapshot(), patch))
	e.OnTaskBudgetUpdated(task)
	if !task.lifecycleSnapshot().Paused || !e.IsPaused(taskID) {
		t.Fatal("raising budget must NEVER unpause a user-paused task")
	}
	select {
	case <-task.notify:
		t.Fatal("user-paused task must not be woken on budget update")
	default:
	}

	// Once user resumes task, budget increase wakes waiting_budget -> ready!
	task.updateLifecycle(func(s *taskLifecycleState) { s.Paused = false })
	e.paused.Delete(taskID)
	e.SetPlannerHealth(taskID, PlannerHealthWaitingBudget, "old", time.Time{}, 0)
	e.OnTaskBudgetUpdated(task)
	if ph := e.PlannerHealth(taskID); ph.State != PlannerHealthReady {
		t.Fatalf("expected PlannerHealthReady after budget raise on unpaused task, got %s", ph.State)
	}
}
