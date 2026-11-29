package server

import (
	"context"
	"encoding/json"
	"fmt"
	"iter"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Alexander4731/Vestrail/agent"
	"github.com/Alexander4731/Vestrail/guard"
	"github.com/Alexander4731/Vestrail/kernel"
	"github.com/Autumn-27/norma/llm"
	actool "github.com/Autumn-27/norma/tool"
)

type elasticFixtureProvider struct{ calls atomic.Int64 }

func (p *elasticFixtureProvider) Stream(context.Context, llm.CompletionRequest) iter.Seq2[llm.StreamEvent, error] {
	panic("non-streaming fixture")
}
func (p *elasticFixtureProvider) Complete(context.Context, llm.CompletionRequest) (llm.Message, string, llm.Usage, error) {
	return llm.Message{Role: llm.RoleAssistant, Content: []llm.ContentBlock{{Type: llm.BlockToolUse, ID: fmt.Sprint(p.calls.Add(1)), Name: "hold_fixture", Input: json.RawMessage(`{}`)}}}, "tool_use", llm.Usage{}, nil
}

func TestElasticPoolClaimsTenIntentsAndDoesNotCancelToolsOnShrink(t *testing.T) {
	oldAugment, oldResolve, oldPrompt := agent.ToolAugment, agent.ToolResolve, agent.PromptOverride
	agent.ToolAugment, agent.ToolResolve, agent.PromptOverride = nil, nil, nil
	defer func() { agent.ToolAugment, agent.ToolResolve, agent.PromptOverride = oldAugment, oldResolve, oldPrompt }()
	m, err := NewManager(t.TempDir(), "")
	if err != nil {
		t.Skipf("isolated postgres required: %v", err)
	}
	defer m.Close()
	task, err := m.CreateTask("elastic fixture", "local tools only", nil, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer m.DeleteTask(task.ID, DeleteTaskOptions{})
	for i := 0; i < 10; i++ {
		if _, err := task.Store.AddIntent(map[string]any{"summary": fmt.Sprint("independent fixture ", i)}, 1, nil, "fixture"); err != nil {
			t.Fatal(err)
		}
	}
	entered := make(chan struct{}, 20)
	var cancelled atomic.Int32
	hold := actool.Build(actool.Spec{Name: "hold_fixture", Schema: map[string]any{"type": "object"}, Run: func(ctx context.Context, _ json.RawMessage, _ *actool.ToolContext) (actool.Result, error) {
		entered <- struct{}{}
		<-ctx.Done()
		cancelled.Add(1)
		return actool.Text("fixture stopped"), ctx.Err()
	}})
	worker := agent.NewWorker(&elasticFixtureProvider{}, "fixture", m.dir, nil, 32000, 0, hold)
	worker.SetNonStreaming(func() bool { return true })
	e := NewEngine(m)
	e.SetAuthoritativeAgentResolver(func(*Task) (*agent.Planner, *agent.Worker) { return nil, worker })
	ctx, cancel := context.WithCancel(t.Context())
	runtime := e.registerTaskRoutines(ctx, task.ID, 0)
	defer func() { cancel(); runtime.wg.Wait() }()
	e.started.Store(task.ID, true)
	setWorkers := func(n int) {
		task.SetBudgetOverrides(kernel.TaskBudgetOverrides{MaxWorkers: &n})
		e.OnTaskBudgetUpdated(task)
	}
	waitStarted := func(n int) {
		t.Helper()
		timer := time.NewTimer(2 * time.Second)
		defer timer.Stop()
		for range n {
			select {
			case <-entered:
			case <-timer.C:
				t.Fatal("workers failed to claim ready independent intents within two seconds")
			}
		}
	}
	setWorkers(2)
	waitStarted(2)
	setWorkers(10)
	waitStarted(8)
	setWorkers(3)
	if cancelled.Load() != 0 {
		t.Fatal("shrinking cancelled in-flight tools")
	}
	if draining := e.DrainingWorkerLoops(task.ID); draining != 7 {
		t.Fatalf("draining workers=%d, want 7", draining)
	}
	nodes, err := task.Store.IntentsInState("running")
	if err != nil || len(nodes) != 10 || e.ActiveWorkerLoops(task.ID) != 3 {
		t.Fatalf("shrink lost ownership: running=%d loops=%d err=%v", len(nodes), e.ActiveWorkerLoops(task.ID), err)
	}
}

func TestElasticWorkerPoolLiveScaleUpAndGracefulScaleDown(t *testing.T) {
	m := &Manager{tasks: map[string]*Task{}}
	e := NewEngine(m)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	w2 := 2
	task := &Task{
		ID:              "88",
		Goal:            "scale test",
		Guard:           guard.New(),
		notify:          make(chan struct{}, 1),
		BudgetOverrides: kernel.TaskBudgetOverrides{MaxWorkers: &w2},
	}
	m.tasks["88"] = task

	// Mark task runtime started without requiring PostgreSQL ExplorationStore.
	e.started.Store("88", true)
	_ = e.registerTaskRoutines(ctx, "88", 0)
	e.reconcileTaskWorkersLive(task)

	waitLoops := func(want int) {
		t.Helper()
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if e.ActiveWorkerLoops("88") == want {
				return
			}
			time.Sleep(15 * time.Millisecond)
		}
		t.Fatalf("expected active worker loops=%d, got %d", want, e.ActiveWorkerLoops("88"))
	}

	waitLoops(2)

	// Hot scale up 2 -> 8!
	w8 := 8
	task.SetBudgetOverrides(kernel.TaskBudgetOverrides{MaxWorkers: &w8})
	e.OnTaskBudgetUpdated(task)
	waitLoops(8)
	wp := e.WorkerPoolStatus(task)
	if wp.Desired != 8 || wp.NeedDispatch != 9 || wp.IdleReason == "" {
		t.Fatalf("unexpected WorkerPoolStatus at 8 workers: %+v", wp)
	}

	// Hot scale down 8 -> 3 (graceful drain)!
	w3 := 3
	task.SetBudgetOverrides(kernel.TaskBudgetOverrides{MaxWorkers: &w3})
	e.OnTaskBudgetUpdated(task)
	waitLoops(3)
}

func TestStuckDetectorCatchesAlternatingABLoop(t *testing.T) {
	fg := newWorkerFailureGuard(nil)
	fg.progress = true

	// Simulate A -> B -> A -> B alternating identical calls & outputs.
	fg.after("Bash", []byte(`{"command":"curl -s http://target/a"}`), false, []byte(`"same-a"`))
	fg.after("Bash", []byte(`{"command":"curl -s http://target/b"}`), false, []byte(`"same-b"`))
	fg.after("Bash", []byte(`{"command":"curl -s http://target/a"}`), false, []byte(`"same-a"`))
	fg.after("Bash", []byte(`{"command":"curl -s http://target/b"}`), false, []byte(`"same-b"`))

	blocked, reason, _ := fg.reserveBefore("Bash", []byte(`{"command":"curl -s http://target/a"}`))
	if !blocked || !strings.Contains(reason, "【循环纠偏】") {
		t.Fatalf("expected StuckDetector to steer alternating A<->B cycle, got blocked=%v reason=%q", blocked, reason)
	}
}
