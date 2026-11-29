package server

import (
	"context"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Alexander4731/Vestrail/agent"
	"github.com/Alexander4731/Vestrail/db"
	"github.com/Alexander4731/Vestrail/kernel"
	actool "github.com/Autumn-27/norma/tool"
)

type reviewToolUsage struct{}

func (reviewToolUsage) InsertToolUsage(*db.ToolUsage) error { return nil }

func TestBoundaryRegressionRawInputSurvivesBothDecorators(t *testing.T) {
	base := actool.Build(actool.Spec{Name: "fixture", Schema: map[string]any{"type": "object"}, RawInput: true})
	tool := meterTool(agent.DecorateTool(base, "", nil), reviewToolUsage{}, "fixture", "worker", agent.RunInfo{})
	raw, ok := tool.(interface{ AcceptsRawInput() bool })
	if !ok || !raw.AcceptsRawInput() {
		t.Fatal("raw-input option lost through decorators")
	}
}

func reviewEngineTask(t *testing.T) (*Engine, *Task) {
	t.Helper()
	m, err := NewManager(t.TempDir(), "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { m.Close() })
	task, err := m.CreateTask("review fixture", "local tests only", nil, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	e := NewEngine(m)
	e.SetAuthoritativeAgentResolver(func(*Task) (*agent.Planner, *agent.Worker) { return nil, nil })
	t.Cleanup(func() { e.StopTask(task.ID) })
	return e, task
}

func reviewPatchTimeout(t *testing.T, s *Server, task *Task) {
	t.Helper()
	request := httptest.NewRequest("PATCH", "/api/tasks/"+task.ID+"/budget", strings.NewReader(`{"timeout_seconds":90}`))
	request.SetPathValue("id", task.ID)
	recorder := httptest.NewRecorder()
	s.patchTaskBudget(recorder, request)
	if recorder.Code != 200 {
		t.Fatalf("budget patch: %d %s", recorder.Code, recorder.Body.String())
	}
}

func TestBoundaryRegressionHotTimeoutFromZeroStartsClock(t *testing.T) {
	e, task := reviewEngineTask(t)
	e.registerTaskRoutines(t.Context(), task.ID, 0)
	e.started.Store(task.ID, true)
	reviewPatchTimeout(t, &Server{m: e.m, engine: e, ctx: t.Context()}, task)
	lc := task.lifecycleSnapshot()
	deadline := e.taskDeadline(task)
	if lc.FirstRunAt == 0 || deadline != lc.FirstRunAt+90 {
		t.Fatalf("hot timeout did not start clock: first=%d deadline=%d", lc.FirstRunAt, deadline)
	}
}

func TestBoundaryRegressionColdBudgetPatchUsesServerContext(t *testing.T) {
	e, task := reviewEngineTask(t)
	root, cancel := context.WithCancel(t.Context())
	defer cancel()
	reviewPatchTimeout(t, &Server{m: e.m, engine: e, ctx: root}, task)
	cancel()
	e.runtimeMu.Lock()
	runtime := e.runtimes[task.ID]
	e.runtimeMu.Unlock()
	if runtime == nil {
		t.Fatal("expected deadline coordinator runtime")
	}
	if runtime.ctx.Err() == nil {
		t.Fatal("cold budget PATCH created a runtime which survives cancellation of the server root context")
	}
}

func TestEngineRootDoesNotInheritFirstTaskCancellation(t *testing.T) {
	root, cancelRoot := context.WithCancel(t.Context())
	defer cancelRoot()
	engine := newEngine(nil, root)
	first, cancelFirst := context.WithCancel(root)
	firstRuntime := engine.registerTaskRoutines(first, "first", 0)
	defer firstRuntime.cancel()
	cancelFirst()
	secondRuntime := engine.registerTaskRoutines(nil, "second", 0)
	defer secondRuntime.cancel()
	if secondRuntime.ctx.Err() != nil {
		t.Fatal("first task cancellation poisoned engine root")
	}
	cancelRoot()
	if firstRuntime.ctx.Err() == nil || secondRuntime.ctx.Err() == nil {
		t.Fatal("server root cancellation did not stop all task runtimes")
	}
}

func TestBoundaryRegressionBudgetSettlementRecoversButHonorsPause(t *testing.T) {
	e, task := reviewEngineTask(t)
	limit := int64(1000)
	task.SetBudgetOverrides(kernel.TaskBudgetOverrides{TaskTokenBudget: &limit})
	usage := db.LLMUsage{TaskID: task.ID, CallID: "review-settlement-" + task.ID, AttemptID: 1}
	if err := e.AdmitLLMAttempt(t.Context(), usage, 800); err != nil {
		t.Fatal(err)
	}
	denied := db.LLMUsage{TaskID: task.ID, CallID: "review-denied-" + task.ID, AttemptID: 1}
	if err := e.AdmitLLMAttempt(t.Context(), denied, 300); !errors.Is(err, ErrTaskTokenBudgetExceeded) {
		t.Fatalf("unexpected admission: %v", err)
	}
	if e.PlannerHealth(task.ID).State != PlannerHealthWaitingBudget {
		t.Fatal("fixture did not enter waiting_budget")
	}
	usage.InputTokens, usage.OutputTokens, usage.UsageKnown = 90, 10, true
	if err := e.m.pg.InsertLLMUsage(&usage); err != nil {
		t.Fatal(err)
	}
	e.OnLLMUsageRecorded(usage)
	if e.PlannerHealth(task.ID).State != PlannerHealthReady {
		t.Fatal("settlement did not restore ready")
	}
	select {
	case <-task.notify:
	default:
		t.Fatal("settlement did not notify")
	}
	task.updateLifecycle(func(state *taskLifecycleState) { state.Paused = true })
	e.SetPlannerHealth(task.ID, PlannerHealthWaitingBudget, "review", time.Time{}, 0)
	e.OnLLMUsageRecorded(usage)
	if e.PlannerHealth(task.ID).State != PlannerHealthWaitingBudget {
		t.Fatal("settlement changed a paused task")
	}
	select {
	case <-task.notify:
		t.Fatal("settlement notified a paused task")
	default:
	}
}
