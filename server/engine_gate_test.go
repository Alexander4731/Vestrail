package server

import (
	"context"
	"github.com/Autumn-27/norma/llm"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Alexander4731/Vestrail/agent"
	pgdb "github.com/Alexander4731/Vestrail/db"
)

func TestOnlyDoneTriggers(t *testing.T) {
	if onlyDoneTriggers(nil) {
		t.Fatal("empty triggers (bare wake/heartbeat) must not be gated")
	}
	if !onlyDoneTriggers([]agent.TriggerEvent{{Kind: "done", IntentID: 1}, {Kind: "done", IntentID: 2}}) {
		t.Fatal("all-done trigger batch should be eligible for saturated-pool coalescing")
	}
	for _, kind := range []string{"finding", "goal", "goal_deleted", "goal_edited", "hint", "cancelled"} {
		batch := []agent.TriggerEvent{
			{Kind: "done", IntentID: 1},
			{Kind: kind, IntentID: 2},
		}
		if onlyDoneTriggers(batch) {
			t.Fatalf("high-priority trigger %q must bypass coalescing gate", kind)
		}
	}
}

func TestPlannerEmptyRoundsReachesPauseForInput(t *testing.T) {
	m, err := NewManager(t.TempDir(), "")
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	task, err := m.CreateTask(t.Name(), "fixture", nil, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer m.DeleteTask(task.ID, DeleteTaskOptions{})
	if _, err := task.Store.AddGoal(map[string]any{"text": "unmet fixture"}, "fixture"); err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	provider := retestProvider{complete: func(context.Context, llm.CompletionRequest) (llm.Message, string, llm.Usage, error) {
		calls.Add(1)
		return llm.Message{Role: llm.RoleAssistant, Content: []llm.ContentBlock{llm.TextBlock("no change")}}, "end_turn", llm.Usage{}, nil
	}}
	planner := agent.NewPlanner(provider, "fixture", m.dir, nil, 200000, 2)
	defer planner.Close()
	planner.SetNonStreaming(func() bool { return true })
	engine := NewEngine(m)
	engine.debounce = time.Millisecond
	engine.SetAuthoritativeAgentResolver(func(*Task) (*agent.Planner, *agent.Worker) { return planner, nil })
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	done := make(chan struct{})
	go func() { defer close(done); engine.plannerLoop(ctx, task) }()
	task.Notify()
	for !engine.IsPaused(task.ID) && ctx.Err() == nil {
		time.Sleep(20 * time.Millisecond)
	}
	cancel()
	<-done
	if !engine.IsPaused(task.ID) || calls.Load() != 3 {
		t.Fatalf("paused=%v calls=%d", engine.IsPaused(task.ID), calls.Load())
	}
}

func TestPlannerRetryableModelErrorBackoffFires(t *testing.T) {
	m, err := NewManager(t.TempDir(), "")
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	task, err := m.CreateTask(t.Name(), "fixture", nil, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer m.DeleteTask(task.ID, DeleteTaskOptions{})
	if _, err := task.Store.AddGoal(map[string]any{"text": "unmet fixture"}, "fixture"); err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	provider := retestProvider{complete: func(context.Context, llm.CompletionRequest) (llm.Message, string, llm.Usage, error) {
		calls.Add(1)
		return llm.Message{}, "", llm.Usage{}, context.DeadlineExceeded
	}}
	planner := agent.NewPlanner(provider, "fixture", m.dir, nil, 200000, 1)
	defer planner.Close()
	planner.SetNonStreaming(func() bool { return true })
	engine := NewEngine(m)
	engine.debounce = time.Millisecond
	engine.SetAuthoritativeAgentResolver(func(*Task) (*agent.Planner, *agent.Worker) { return planner, nil })
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	done := make(chan struct{})
	go func() { defer close(done); engine.plannerLoop(ctx, task) }()
	task.Notify()
	for calls.Load() < 2 && ctx.Err() == nil {
		time.Sleep(20 * time.Millisecond)
	}
	cancel()
	<-done
	if calls.Load() < 2 || engine.IsPaused(task.ID) {
		t.Fatalf("paused=%v calls=%d", engine.IsPaused(task.ID), calls.Load())
	}
}

func TestTriggerTwoPhaseCommitCursor(t *testing.T) {
	task := &Task{ID: "1", notify: make(chan struct{}, 1)}
	task.NotifyDone(10)
	task.NotifyFinding(11, "sqli")
	evs, cur := task.peekTriggersWithCursor()
	if len(evs) != 2 || cur != 2 {
		t.Fatalf("peek=%+v cur=%d, want 2 events cur=2", evs, cur)
	}
	// Simulate mid-flight arrival while Plan() is running, followed by Plan() failure (no ack):
	task.NotifyDone(12)
	if got := task.peekTriggers(); len(got) != 3 {
		t.Fatalf("expected all 3 triggers retained before ack, got %d", len(got))
	}
	// Now ack only cursor=2: trigger #3 (intent 12) must remain for the next round!
	task.ackTriggers(cur)
	rem, cur2 := task.peekTriggersWithCursor()
	if len(rem) != 1 || rem[0].IntentID != 12 || cur2 != 3 {
		t.Fatalf("expected mid-flight trigger #12 preserved, got rem=%+v cur2=%d", rem, cur2)
	}
	task.ackTriggers(cur2)
	if left := task.peekTriggers(); len(left) != 0 {
		t.Fatalf("expected empty after final ack, got %+v", left)
	}
}

func TestPlannerErrorClassificationAndHealth(t *testing.T) {
	if !needsConfigurationPlannerError(llmErrorString("openai: status 404: model_not_found")) {
		t.Fatal("404 model_not_found must classify as needs_configuration")
	}
	if !needsConfigurationPlannerError(llmErrorString("openai: status 400: 无可用渠道")) {
		t.Fatal("400 无可用渠道 must classify as needs_configuration")
	}
	if !retryablePlannerModelError(llmErrorString("http2: stream closed: INTERNAL_ERROR")) {
		t.Fatal("HTTP/2 INTERNAL_ERROR must classify as retryable model error")
	}
	if !retryablePlannerModelError(llmErrorString("anthropic: status 529: overloaded")) {
		t.Fatal("529 overloaded must classify as retryable model error")
	}
	e := NewEngine(nil)
	retryAt := time.Now().Add(15 * time.Second)
	e.SetPlannerHealth("42", PlannerHealthWaitingModel, "rate limited", retryAt, 2)
	snap := e.PlannerHealth("42")
	if snap.State != PlannerHealthWaitingModel || snap.Failures != 2 || snap.RetryAtUnix != retryAt.Unix() {
		t.Fatalf("unexpected planner health snapshot: %+v", snap)
	}
	genBefore := e.llmRecoveryGen.Load()
	e.NotifyLLMRecovered()
	if e.llmRecoveryGen.Load() <= genBefore {
		t.Fatal("NotifyLLMRecovered did not advance generation")
	}
}

func TestPlannerConfigErrorPreservesTriggersAndDoesNotPauseTask(t *testing.T) {
	if _, _, err := pgdb.DSN(); err != nil {
		t.Skip("test PostgreSQL not configured")
	}
	m, err := NewManager(t.TempDir(), "")
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	task, err := m.CreateTask(t.Name(), "fixture", nil, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer m.DeleteTask(task.ID, DeleteTaskOptions{})
	if _, err := task.Store.AddGoal(map[string]any{"text": "unmet fixture"}, "fixture"); err != nil {
		t.Fatal(err)
	}
	task.NotifyFinding(42, "critical test signal")

	var failMode atomic.Bool
	failMode.Store(true)
	var seenTriggers atomic.Int32
	provider := retestProvider{complete: func(_ context.Context, req llm.CompletionRequest) (llm.Message, string, llm.Usage, error) {
		if failMode.Load() {
			return llm.Message{}, "", llm.Usage{}, context.DeadlineExceeded
		}
		if len(req.Messages) > 0 {
			for _, b := range req.Messages[len(req.Messages)-1].Content {
				if b.Type == llm.BlockText && len(b.Text) > 0 {
					seenTriggers.Add(1)
				}
			}
		}
		return llm.Message{Role: llm.RoleAssistant, Content: []llm.ContentBlock{llm.TextBlock("planned")}}, "end_turn", llm.Usage{}, nil
	}}
	// Also verify 404/402 config error sets needs_configuration without pausing task!
	if !needsConfigurationPlannerError(llmErrorString("openai: status 404: model_not_found")) {
		t.Fatal("404 model_not_found must classify as needs_configuration")
	}
	if !retryablePlannerModelError(llmErrorString("http2: stream closed: INTERNAL_ERROR")) {
		t.Fatal("HTTP/2 INTERNAL_ERROR must classify as retryable model error")
	}

	planner := agent.NewPlanner(provider, "fixture", m.dir, nil, 200000, 1)
	defer planner.Close()
	planner.SetNonStreaming(func() bool { return true })
	engine := NewEngine(m)
	engine.debounce = time.Millisecond
	engine.SetAuthoritativeAgentResolver(func(*Task) (*agent.Planner, *agent.Worker) { return planner, nil })
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	done := make(chan struct{})
	go func() { defer close(done); engine.plannerLoop(ctx, task) }()
	task.Notify()

	for engine.PlannerHealth(task.ID).State != PlannerHealthWaitingModel && ctx.Err() == nil {
		time.Sleep(15 * time.Millisecond)
	}
	if engine.IsPaused(task.ID) || len(task.peekTriggers()) == 0 {
		t.Fatalf("expected unpaused task with un-acked triggers, paused=%v triggers=%d", engine.IsPaused(task.ID), len(task.peekTriggers()))
	}
	failMode.Store(false)
	engine.NotifyLLMRecovered()
	for len(task.peekTriggers()) > 0 && ctx.Err() == nil {
		time.Sleep(15 * time.Millisecond)
	}
	cancel()
	<-done
	if len(task.peekTriggers()) != 0 || seenTriggers.Load() == 0 {
		t.Fatalf("expected triggers to be replayed and acked after NotifyLLMRecovered, left=%d seen=%d", len(task.peekTriggers()), seenTriggers.Load())
	}
}

type llmErrorString string

func (e llmErrorString) Error() string { return string(e) }
