package server

import (
	"context"
	"encoding/json"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Alexander4731/Vestrail/agent"
	"github.com/Alexander4731/Vestrail/db"
	"github.com/Autumn-27/norma/llm"
)

func TestPlannerColdStartDelegatesWithoutDirectTools(t *testing.T) {
	t.Setenv("VESTRAIL_PLANNER_ALLOW_DIRECT_PROBE", "")
	m, err := NewManager(t.TempDir(), "")
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	task, err := m.CreateTask(t.Name(), "local fixture only", nil, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer m.DeleteTask(task.ID, DeleteTaskOptions{})
	oldResolve, oldAugment := agent.ToolResolve, agent.ToolAugment
	agent.ToolResolve, agent.ToolAugment = nil, nil
	defer func() { agent.ToolResolve, agent.ToolAugment = oldResolve, oldAugment }()
	calls := 0
	provider := retestProvider{complete: func(_ context.Context, req llm.CompletionRequest) (llm.Message, string, llm.Usage, error) {
		calls++
		for _, tool := range req.Tools {
			switch tool.Name {
			case "Bash", "WebFetch", "LS", "Glob", "Grep":
				t.Errorf("direct tool exposed: %s", tool.Name)
			}
		}
		if calls == 1 {
			return llm.Message{Role: llm.RoleAssistant, Content: []llm.ContentBlock{{Type: llm.BlockToolUse, ID: "dispatch", Name: "add_intent", Input: json.RawMessage(`{"summary":"Inspect local fixture metadata","scope":"local fixture","deliverable":"Record observed metadata"}`)}}}, "tool_use", llm.Usage{}, nil
		}
		return llm.Message{Role: llm.RoleAssistant, Content: []llm.ContentBlock{llm.TextBlock("Delegated to Worker.")}}, "end_turn", llm.Usage{}, nil
	}}
	planner := agent.NewPlanner(provider, "fixture", m.dir, nil, 32000, 8)
	defer planner.Close()
	planner.SetNonStreaming(func() bool { return true })
	id, _ := strconv.ParseInt(task.ID, 10, 64)
	_, _, err = planner.Plan(t.Context(), id, nil, task.Store, task.Goal, nil, func(db.Activity) {})
	if err != nil {
		t.Fatal(err)
	}
	nodes, err := task.Store.ListByKind(db.KindIntent, 10)
	if err != nil || len(nodes) != 1 || nodes[0].State != "open" {
		t.Fatalf("dispatch=%v err=%v calls=%d", nodes, err, calls)
	}
	if onlyDoneTriggers([]agent.TriggerEvent{{Kind: "done"}, {Kind: "patrol_alert"}}) {
		t.Fatal("patrol delayed by saturation cooldown")
	}
}

func TestPlannerPatrolCooldownAndProgressSnapshot(t *testing.T) {
	e := NewEngine(nil)
	task := &Task{ID: "fixture", notify: make(chan struct{}, 1)}
	_, cancel := context.WithCancelCause(t.Context())
	defer cancel(nil)
	e.registerWork(1, cancel)
	g := newWorkerFailureGuardWithBudget(cancel, 10)
	g.probeToolCount = 6
	e.work[1].taskID = task.ID
	e.work[1].startedAt = time.Now()
	e.work[1].guard = g
	now := time.Now()
	if got := e.patrolWorkers(task, now); got != 1 {
		t.Fatalf("initial wake=%d", got)
	}
	if got := e.patrolWorkers(task, now.Add(20*time.Second)); got != 0 {
		t.Fatalf("cooldown wake=%d", got)
	}
	if got := e.patrolWorkers(task, now.Add(90*time.Second)); got != 1 {
		t.Fatalf("renewed wake=%d", got)
	}
	g.mu.Lock()
	g.meaningfulWrites = 1
	g.lastProgressAt = now
	g.mu.Unlock()
	if got := e.patrolWorkers(task, now.Add(100*time.Second)); got != 0 {
		t.Fatalf("healthy wake=%d", got)
	}
	if len(task.peekTriggers()) != 2 {
		t.Fatal("unexpected trigger count")
	}
}

func TestWorkerStopSteerAndClosingBarrier(t *testing.T) {
	e := NewEngine(nil)
	_, cancel := context.WithCancelCause(t.Context())
	defer cancel(nil)
	e.registerWork(1, cancel)
	closed := atomic.Bool{}
	hooks := steerHooks{drain: func() (string, bool) { return e.drainSteer(1) }, close: func() (string, bool) {
		e.workMu.Lock()
		defer e.workMu.Unlock()
		e.work[1].closing = true
		closed.Store(true)
		return "", false
	}}
	if err := e.SteerWork(1, "late user guide"); err != nil {
		t.Fatal(err)
	}
	_, blocking, _ := hooks.Stop(t.Context(), nil)
	if len(blocking) != 1 || closed.Load() {
		t.Fatal("queued guide lost at Stop")
	}
	_, _, _ = hooks.Stop(t.Context(), nil)
	if !closed.Load() {
		t.Fatal("closing barrier missing")
	}
	if err := e.SteerWork(1, "after close"); err == nil {
		t.Fatal("steered a closed worker")
	}
}

func TestWorkerSteerWaitsForPersistenceOutsideLock(t *testing.T) {
	e := NewEngine(nil)
	_, cancel := context.WithCancelCause(t.Context())
	defer cancel(nil)
	e.registerWork(1, cancel)
	input, err := e.admitWorkSteer(1, "durable guide")
	if err != nil {
		t.Fatal(err)
	}
	delivered := make(chan string, 1)
	go func() { message, _ := e.drainWorkSteer(1, true); delivered <- message }()
	select {
	case <-delivered:
		t.Fatal("guide delivered before persistence")
	case <-time.After(20 * time.Millisecond):
	}
	if !e.workMu.TryLock() {
		t.Fatal("workMu held during persistence")
	}
	e.workMu.Unlock()
	close(input.ready)
	select {
	case message := <-delivered:
		if message != "durable guide" {
			t.Fatal(message)
		}
	case <-time.After(time.Second):
		t.Fatal("guide lost")
	}
	e.drainWorkSteer(1, true)
	if err := e.SteerWork(1, "after closing"); err == nil {
		t.Fatal("closing barrier bypassed")
	}
}

func TestAutomaticOperatorFailureClassificationAndBudgetExemption(t *testing.T) {
	g := newWorkerFailureGuardWithBudget(nil, 1)
	var requests int
	g.operatorRequest = func(category, host string) {
		requests++
		if category != "network_unreachable" || host != "fixture.example" {
			t.Errorf("unexpected request %s/%s", category, host)
		}
	}
	for range 3 {
		g.after("WebFetch", []byte(`{"url":"https://fixture.example/"}`), true, []byte(`"dial tcp: connection refused"`))
	}
	if requests != 1 {
		t.Fatalf("requests=%d", requests)
	}
	g.probeToolCount = 1
	if blocked, _ := g.before("ask_operator", nil); blocked {
		t.Fatal("budget blocked ask_operator")
	}
	if category, _ := operatorFailure([]byte(`{"url":"https://fixture.example/"}`), []byte(`{"status":401}`)); category != "auth_required" {
		t.Fatal("401 missed")
	}
	if category, _ := operatorFailure([]byte(`{"url":"https://fixture.example/"}`), []byte(`{"message":"401 entries scanned"}`)); category != "" {
		t.Fatal("numeric content classified as HTTP status")
	}
}
