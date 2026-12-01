package server

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/Alexander4731/Vestrail/kernel"
	"github.com/Autumn-27/norma/harness"
)

const (
	settingWorkerMaxToolCalls  = "worker_max_tool_calls"
	settingWorkerTokenBudget   = "worker_token_budget"
	settingTaskTokenBudget     = "task_token_budget"
	settingGoalsMaxTurns       = "goals_max_turns"
	settingIgnoreIntentToolCap = "ignore_intent_tool_cap"
	settingOASTEnabled         = "oast_enabled"
	settingOASTServerURL       = "oast_server_url"

	defaultGoalsMaxTurns = 12
)

// ErrTaskTokenBudgetExceeded signals that a task's cumulative fresh-token budget
// (settled + in-flight reservations) has been exhausted.
var ErrTaskTokenBudgetExceeded = errors.New("任务累计实际消耗 Token 预算已达上限")

func isTaskTokenBudgetError(err error) bool {
	return err != nil && errors.Is(err, ErrTaskTokenBudgetExceeded)
}

// OptionalInt decodes tri-state JSON integers:
//   - omitted field: Set=false
//   - null:          Set=true, Value=nil (clear override -> inherit global)
//   - integer >= 0:  Set=true, Value=&n  (0 = unlimited, >0 = explicit cap)
type OptionalInt struct {
	Set   bool
	Value *int
}

func (o *OptionalInt) UnmarshalJSON(data []byte) error {
	o.Set = true
	trimmed := bytes.TrimSpace(data)
	if bytes.Equal(trimmed, []byte("null")) {
		o.Value = nil
		return nil
	}
	var n int
	if err := json.Unmarshal(trimmed, &n); err != nil {
		return err
	}
	o.Value = &n
	return nil
}

// OptionalInt64 decodes tri-state JSON 64-bit integers.
type OptionalInt64 struct {
	Set   bool
	Value *int64
}

func (o *OptionalInt64) UnmarshalJSON(data []byte) error {
	o.Set = true
	trimmed := bytes.TrimSpace(data)
	if bytes.Equal(trimmed, []byte("null")) {
		o.Value = nil
		return nil
	}
	var n int64
	if err := json.Unmarshal(trimmed, &n); err != nil {
		return err
	}
	o.Value = &n
	return nil
}

// OptionalBool decodes tri-state JSON booleans.
type OptionalBool struct {
	Set   bool
	Value *bool
}

func (o *OptionalBool) UnmarshalJSON(data []byte) error {
	o.Set = true
	trimmed := bytes.TrimSpace(data)
	if bytes.Equal(trimmed, []byte("null")) {
		o.Value = nil
		return nil
	}
	var b bool
	if err := json.Unmarshal(trimmed, &b); err != nil {
		return err
	}
	o.Value = &b
	return nil
}

// TaskBudgetPatch applies partial tri-state updates to a task's budget overrides.
type TaskBudgetPatch struct {
	WorkerMaxTurns      OptionalInt   `json:"worker_max_turns"`
	WorkerRunSeconds    OptionalInt   `json:"worker_run_seconds"`
	WorkerMaxToolCalls  OptionalInt   `json:"worker_max_tool_calls"`
	WorkerTokenBudget   OptionalInt64 `json:"worker_token_budget"`
	PlannerMaxTurns     OptionalInt   `json:"planner_max_turns"`
	PlannerRunSeconds   OptionalInt   `json:"planner_run_seconds"`
	GoalsMaxTurns       OptionalInt   `json:"goals_max_turns"`
	TaskTokenBudget     OptionalInt64 `json:"task_token_budget"`
	MaxWorkers          OptionalInt   `json:"max_workers"`
	Workers             OptionalInt   `json:"workers"`
	TimeoutSeconds      OptionalInt   `json:"timeout_seconds"`
	IgnoreIntentToolCap OptionalBool  `json:"ignore_intent_tool_cap"`
}

func validateNonNegOptInt(name string, opt OptionalInt, minPositive bool) error {
	if !opt.Set || opt.Value == nil {
		return nil
	}
	if minPositive && *opt.Value <= 0 {
		return fmt.Errorf("%s 必须 > 0（或传 null 继承全局）", name)
	}
	if *opt.Value < 0 {
		return fmt.Errorf("%s 不能为负数（0=不限，null=继承全局）", name)
	}
	return nil
}

func validateNonNegOptInt64(name string, opt OptionalInt64) error {
	if !opt.Set || opt.Value == nil {
		return nil
	}
	if *opt.Value < 0 {
		return fmt.Errorf("%s 不能为负数（0=不限，null=继承全局）", name)
	}
	return nil
}

func (p TaskBudgetPatch) Validate() error {
	for _, chk := range []struct {
		name string
		opt  OptionalInt
		pos  bool
	}{
		{"worker_max_turns", p.WorkerMaxTurns, false},
		{"worker_run_seconds", p.WorkerRunSeconds, false},
		{"worker_max_tool_calls", p.WorkerMaxToolCalls, false},
		{"planner_max_turns", p.PlannerMaxTurns, false},
		{"planner_run_seconds", p.PlannerRunSeconds, false},
		{"goals_max_turns", p.GoalsMaxTurns, false},
		{"max_workers", p.MaxWorkers, true},
		{"workers", p.Workers, true},
		{"timeout_seconds", p.TimeoutSeconds, false},
	} {
		if err := validateNonNegOptInt(chk.name, chk.opt, chk.pos); err != nil {
			return err
		}
	}
	if err := validateNonNegOptInt64("worker_token_budget", p.WorkerTokenBudget); err != nil {
		return err
	}
	if err := validateNonNegOptInt64("task_token_budget", p.TaskTokenBudget); err != nil {
		return err
	}
	return nil
}

func applyBudgetPatch(base kernel.TaskBudgetOverrides, p TaskBudgetPatch) kernel.TaskBudgetOverrides {
	out := base.Clone()
	applyInt := func(dst **int, opt OptionalInt) {
		if !opt.Set {
			return
		}
		if opt.Value == nil {
			*dst = nil
			return
		}
		v := *opt.Value
		*dst = &v
	}
	applyInt64 := func(dst **int64, opt OptionalInt64) {
		if !opt.Set {
			return
		}
		if opt.Value == nil {
			*dst = nil
			return
		}
		v := *opt.Value
		*dst = &v
	}
	applyInt(&out.WorkerMaxTurns, p.WorkerMaxTurns)
	applyInt(&out.WorkerRunSeconds, p.WorkerRunSeconds)
	applyInt(&out.WorkerMaxToolCalls, p.WorkerMaxToolCalls)
	applyInt64(&out.WorkerTokenBudget, p.WorkerTokenBudget)
	applyInt(&out.PlannerMaxTurns, p.PlannerMaxTurns)
	applyInt(&out.PlannerRunSeconds, p.PlannerRunSeconds)
	applyInt(&out.GoalsMaxTurns, p.GoalsMaxTurns)
	applyInt64(&out.TaskTokenBudget, p.TaskTokenBudget)
	applyInt(&out.MaxWorkers, p.MaxWorkers)
	if p.Workers.Set {
		applyInt(&out.MaxWorkers, p.Workers)
	}
	applyInt(&out.TimeoutSeconds, p.TimeoutSeconds)
	if p.IgnoreIntentToolCap.Set {
		if p.IgnoreIntentToolCap.Value == nil {
			out.IgnoreIntentToolCap = nil
		} else {
			v := *p.IgnoreIntentToolCap.Value
			out.IgnoreIntentToolCap = &v
		}
	}
	return out
}

func (t *Task) BudgetOverridesSnapshot() kernel.TaskBudgetOverrides {
	if t == nil {
		return kernel.TaskBudgetOverrides{}
	}
	budget, _ := t.budgetSnapshot()
	return budget
}

func (t *Task) budgetSnapshot() (kernel.TaskBudgetOverrides, int) {
	t.budgetMu.RLock()
	defer t.budgetMu.RUnlock()
	return t.BudgetOverrides.Clone(), t.TimeoutSeconds
}

func (t *Task) timeoutSeconds() int {
	t.budgetMu.RLock()
	defer t.budgetMu.RUnlock()
	return t.TimeoutSeconds
}

func (t *Task) SetBudgetOverrides(ov kernel.TaskBudgetOverrides) {
	if t == nil {
		return
	}
	t.budgetMu.Lock()
	t.BudgetOverrides = ov.Clone()
	t.budgetMu.Unlock()
}

// --- Global Budget & OAST Settings on Manager ---

func (m *Manager) WorkerMaxToolCalls() int {
	if m == nil || m.pg == nil {
		return 0
	}
	v, ok, err := m.pg.GetSetting(settingWorkerMaxToolCalls)
	if err != nil || !ok {
		return 0
	}
	n, err := strconv.Atoi(strings.TrimSpace(v))
	if err != nil || n < 0 {
		return 0
	}
	return n
}

func (m *Manager) SetWorkerMaxToolCalls(n int) error {
	if n < 0 {
		return fmt.Errorf("worker_max_tool_calls 不能为负数")
	}
	return m.pg.SetSetting(settingWorkerMaxToolCalls, strconv.Itoa(n))
}

func (m *Manager) WorkerTokenBudget() int64 {
	if m == nil || m.pg == nil {
		return 0
	}
	v, ok, err := m.pg.GetSetting(settingWorkerTokenBudget)
	if err != nil || !ok {
		return 0
	}
	n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
	if err != nil || n < 0 {
		return 0
	}
	return n
}

func (m *Manager) SetWorkerTokenBudget(n int64) error {
	if n < 0 {
		return fmt.Errorf("worker_token_budget 不能为负数")
	}
	return m.pg.SetSetting(settingWorkerTokenBudget, strconv.FormatInt(n, 10))
}

func (m *Manager) TaskTokenBudget() int64 {
	if m == nil || m.pg == nil {
		return 0
	}
	v, ok, err := m.pg.GetSetting(settingTaskTokenBudget)
	if err != nil || !ok {
		return 0
	}
	n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
	if err != nil || n < 0 {
		return 0
	}
	return n
}

func (m *Manager) SetTaskTokenBudget(n int64) error {
	if n < 0 {
		return fmt.Errorf("task_token_budget 不能为负数")
	}
	return m.pg.SetSetting(settingTaskTokenBudget, strconv.FormatInt(n, 10))
}

func (m *Manager) GoalsMaxTurns() int {
	if m == nil || m.pg == nil {
		return defaultGoalsMaxTurns
	}
	v, ok, err := m.pg.GetSetting(settingGoalsMaxTurns)
	if err != nil || !ok {
		return defaultGoalsMaxTurns
	}
	n, err := strconv.Atoi(strings.TrimSpace(v))
	if err != nil || n < 0 {
		return defaultGoalsMaxTurns
	}
	return n
}

func (m *Manager) SetGoalsMaxTurns(n int) error {
	if n < 0 {
		return fmt.Errorf("goals_max_turns 不能为负数（0=不限）")
	}
	return m.pg.SetSetting(settingGoalsMaxTurns, strconv.Itoa(n))
}

func (m *Manager) IgnoreIntentToolCap() bool {
	if m == nil || m.pg == nil {
		return true
	}
	return m.pg.GetBool(settingIgnoreIntentToolCap, true)
}

func (m *Manager) SetIgnoreIntentToolCap(on bool) error {
	return m.pg.SetBool(settingIgnoreIntentToolCap, on)
}

func (m *Manager) OASTEnabled() bool {
	if m == nil || m.pg == nil {
		return true
	}
	return m.pg.GetBool(settingOASTEnabled, true)
}

func (m *Manager) SetOASTEnabled(on bool) error {
	return m.pg.SetBool(settingOASTEnabled, on)
}

func (m *Manager) OASTServerURL() string {
	if m == nil || m.pg == nil {
		return ""
	}
	v, _, _ := m.pg.GetSetting(settingOASTServerURL)
	return strings.TrimSpace(v)
}

func (m *Manager) SetOASTServerURL(raw string) error {
	raw = strings.TrimSpace(raw)
	if raw != "" && !strings.HasPrefix(raw, "http://") && !strings.HasPrefix(raw, "https://") {
		return fmt.Errorf("oast_server_url 需以 http:// 或 https:// 开头（留空使用默认公共 Interactsh 节点）")
	}
	return m.pg.SetSetting(settingOASTServerURL, raw)
}

// UpdateTaskBudgetOverrides persists and hot-applies a task's budget overrides.
func (m *Manager) UpdateTaskBudgetOverrides(taskID string, rawPatch map[string]json.RawMessage, patch TaskBudgetPatch) (*Task, error) {
	if err := patch.Validate(); err != nil {
		return nil, err
	}
	finishTaskState := m.taskStateIO.begin()
	defer finishTaskState()
	id, err := strconv.ParseInt(taskID, 10, 64)
	if err != nil || id <= 0 {
		return nil, nil
	}
	m.mu.RLock()
	task := m.tasks[taskID]
	m.mu.RUnlock()
	if task == nil {
		return nil, nil
	}
	if rawPatch != nil {
		if rawWorkers, ok := rawPatch["workers"]; ok {
			if _, hasMax := rawPatch["max_workers"]; !hasMax {
				rawPatch["max_workers"] = rawWorkers
			}
		}
	}
	if m.pg != nil && rawPatch != nil {
		updated, err := m.pg.UpdateTaskBudgetOverrides(id, rawPatch)
		if err != nil {
			return nil, err
		}
		if updated == nil {
			return nil, nil
		}
		task.budgetMu.Lock()
		task.TimeoutSeconds = updated.TimeoutSeconds
		task.BudgetOverrides = updated.BudgetOverrides.Clone()
		task.budgetMu.Unlock()
		task.updateLifecycle(func(state *taskLifecycleState) {
			state.DeadlineAt = unixOrZero(updated.DeadlineAt)
		})
		return task, nil
	}
	task.budgetMu.Lock()
	next := applyBudgetPatch(task.BudgetOverrides, patch)
	if patch.TimeoutSeconds.Set {
		if patch.TimeoutSeconds.Value == nil {
			task.TimeoutSeconds = 0
		} else {
			task.TimeoutSeconds = *patch.TimeoutSeconds.Value
		}
	}
	task.BudgetOverrides = next
	task.budgetMu.Unlock()
	return task, nil
}

// EffectiveTaskBudgetDTO presents both raw task overrides and resolved effective values.
type EffectiveTaskBudgetDTO struct {
	Overrides          kernel.TaskBudgetOverrides `json:"overrides"`
	WorkerMaxTurns     int                        `json:"worker_max_turns"`
	WorkerMaxTurnsSrc  string                     `json:"worker_max_turns_source"`
	WorkerRunSeconds   int                        `json:"worker_run_seconds"`
	WorkerRunSecSrc    string                     `json:"worker_run_seconds_source"`
	WorkerMaxToolCalls int                        `json:"worker_max_tool_calls"`
	WorkerToolCallsSrc string                     `json:"worker_max_tool_calls_source"`
	WorkerTokenBudget  int64                      `json:"worker_token_budget"`
	WorkerTokenSrc     string                     `json:"worker_token_budget_source"`
	PlannerMaxTurns    int                        `json:"planner_max_turns"`
	PlannerMaxTurnsSrc string                     `json:"planner_max_turns_source"`
	PlannerRunSeconds  int                        `json:"planner_run_seconds"`
	PlannerRunSecSrc   string                     `json:"planner_run_seconds_source"`
	TaskTokenBudget    int64                      `json:"task_token_budget"`
	TaskTokenSrc       string                     `json:"task_token_budget_source"`
	TaskFreshUsed      int64                      `json:"task_fresh_tokens_used"`
	TaskEstimated      int64                      `json:"task_estimated_tokens"`
	UsageError         string                     `json:"usage_error,omitempty"`
	TaskReserved       int64                      `json:"task_reserved_tokens"`
	Workers            int                        `json:"workers"`
	WorkersSrc         string                     `json:"workers_source"`
	TimeoutSeconds     int                        `json:"timeout_seconds"`
	TimeoutSecSrc      string                     `json:"timeout_seconds_source"`
}

func resolveIntOverride(ov *int, globalVal int) (int, string) {
	if ov != nil {
		return max(0, *ov), "task"
	}
	return max(0, globalVal), "global"
}

func resolveInt64Override(ov *int64, globalVal int64) (int64, string) {
	if ov != nil {
		return max(0, *ov), "task"
	}
	return max(0, globalVal), "global"
}

func (e *Engine) resolveTaskBudgetConfig(t *Task) EffectiveTaskBudgetDTO {
	var ov kernel.TaskBudgetOverrides
	timeoutSec := 0
	if t != nil {
		ov, timeoutSec = t.budgetSnapshot()
	}
	global := e.globalBudgetConfig()
	globalWorkerTurns, globalWorkerSecs := global.workerTurns, global.workerSecs
	globalPlannerTurns, globalPlannerSecs := global.plannerTurns, global.plannerSecs
	globalWorkerTools, globalWorkerTokens := global.workerTools, global.workerTokens
	globalTaskTokens, globalWorkers := global.taskTokens, global.workers
	wTurns, wTurnsSrc := resolveIntOverride(ov.WorkerMaxTurns, globalWorkerTurns)
	wSecs, wSecsSrc := resolveIntOverride(ov.WorkerRunSeconds, globalWorkerSecs)
	wTools, wToolsSrc := resolveIntOverride(ov.WorkerMaxToolCalls, globalWorkerTools)
	wTok, wTokSrc := resolveInt64Override(ov.WorkerTokenBudget, globalWorkerTokens)
	pTurns, pTurnsSrc := resolveIntOverride(ov.PlannerMaxTurns, globalPlannerTurns)
	pSecs, pSecsSrc := resolveIntOverride(ov.PlannerRunSeconds, globalPlannerSecs)
	tTok, tTokSrc := resolveInt64Override(ov.TaskTokenBudget, globalTaskTokens)
	workers, workersSrc := globalWorkers, "global"
	if ov.MaxWorkers != nil && *ov.MaxWorkers > 0 {
		workers, workersSrc = *ov.MaxWorkers, "task"
	}
	tSecSrc := "global"
	if ov.TimeoutSeconds != nil {
		timeoutSec = max(0, *ov.TimeoutSeconds)
		tSecSrc = "task"
	} else if timeoutSec > 0 {
		tSecSrc = "task"
	}
	return EffectiveTaskBudgetDTO{
		Overrides:          ov,
		WorkerMaxTurns:     wTurns,
		WorkerMaxTurnsSrc:  wTurnsSrc,
		WorkerRunSeconds:   wSecs,
		WorkerRunSecSrc:    wSecsSrc,
		WorkerMaxToolCalls: wTools,
		WorkerToolCallsSrc: wToolsSrc,
		WorkerTokenBudget:  wTok,
		WorkerTokenSrc:     wTokSrc,
		PlannerMaxTurns:    pTurns,
		PlannerMaxTurnsSrc: pTurnsSrc,
		PlannerRunSeconds:  pSecs,
		PlannerRunSecSrc:   pSecsSrc,
		TaskTokenBudget:    tTok,
		TaskTokenSrc:       tTokSrc,
		Workers:            max(1, workers),
		WorkersSrc:         workersSrc,
		TimeoutSeconds:     max(0, timeoutSec),
		TimeoutSecSrc:      tSecSrc,
	}
}

func (e *Engine) effectiveProbeToolCap(t *Task, intentCap int) (int, string) {
	eff := e.resolveTaskBudgetConfig(t)
	ignoreIntent := e.globalBudgetConfig().ignoreIntent
	if eff.Overrides.IgnoreIntentToolCap != nil {
		ignoreIntent = *eff.Overrides.IgnoreIntentToolCap
	}
	if ignoreIntent || intentCap <= 0 {
		return eff.WorkerMaxToolCalls, eff.WorkerToolCallsSrc
	}
	if eff.WorkerMaxToolCalls <= 0 {
		return intentCap, "intent"
	}
	if intentCap < eff.WorkerMaxToolCalls {
		return intentCap, "intent"
	}
	return eff.WorkerMaxToolCalls, eff.WorkerToolCallsSrc
}

// ResolveTaskBudget adds ledger state only for reporting, never on a tool or
// deadline polling path. Admission always queries the durable ledger directly.
func (e *Engine) ResolveTaskBudget(t *Task) EffectiveTaskBudgetDTO {
	out := e.resolveTaskBudgetConfig(t)
	if e != nil && e.m != nil && e.m.pg != nil && t != nil {
		used, reserved, estimated, err := e.m.pg.TaskTokenBudgetUsage(t.ID)
		if err != nil {
			out.UsageError = "用量账本暂不可用"
		} else {
			out.TaskFreshUsed, out.TaskReserved, out.TaskEstimated = used, reserved, estimated
		}
	}
	return out
}

func (e *Engine) TaskTokenUsageSnapshot(taskID string) (settled, reserved int64) {
	if e == nil || e.m == nil || e.m.pg == nil || taskID == "" {
		return 0, 0
	}
	settled, reserved, _, err := e.m.pg.TaskTokenBudgetUsage(taskID)
	if err != nil {
		log.Printf("[budget] task %s usage unavailable: %v", taskID, err)
	}
	return settled, reserved
}

func (e *Engine) onTaskTokenBudgetExhausted(t *Task, taskID string, settled, reserved, budget int64, src string) {
	reason := fmt.Sprintf("任务实际消耗 Token 已达预算上限（%d / %d，来源=%s）；在跑意图已进入写回收尾，调高预算后自动续跑", settled, budget, src)
	e.SetPlannerHealth(taskID, PlannerHealthWaitingBudget, reason, time.Time{}, 0)
	// Request graceful settlement on all in-flight workers of this task so they
	// invoke finish_work cleanly instead of losing findings; NEVER set tasks.paused=true.
	e.workerSettle.Range(func(k, v any) bool {
		ws := v.(workerSettleEntry)
		if ws.taskID == taskID && ws.request != nil {
			ws.request(harness.ReasonTokenBudget)
		}
		return true
	})
	if t != nil && t.Store != nil {
		// Emit activity best-effort when backed by store.
		log.Printf("[budget] task %s %s (reserved=%d)", taskID, reason, reserved)
	}
}

type workerSettleEntry struct {
	taskID  string
	request func(harness.TerminalReason)
}

// OnTaskBudgetUpdated reconciles deadlines, waiting_budget state, and worker pool
// sizing immediately after a per-task or global budget update.
// CRITICAL INVARIANT: NEVER unpauses a user-paused task (Paused == true).
func (e *Engine) OnTaskBudgetUpdated(t *Task) {
	if e == nil || t == nil {
		return
	}
	eff := e.ResolveTaskBudget(t)
	settled := eff.TaskFreshUsed + eff.TaskReserved

	// Reconcile wall-clock deadline cache on Engine.
	lc := t.lifecycleSnapshot()
	if eff.TimeoutSeconds <= 0 {
		e.deadline.Delete(t.ID)
	} else {
		if lc.FirstRunAt == 0 && e.Started(t.ID) && !lc.Paused && !lc.Queued && !isTerminalStatus(lc.Status) && !e.IsPaused(t.ID) {
			e.stampFirstRun(t)
			lc = t.lifecycleSnapshot()
		}
		if lc.FirstRunAt > 0 {
			newDL := lc.FirstRunAt + int64(eff.TimeoutSeconds)
			e.deadline.Store(t.ID, newDL)
		}
		if e.m != nil {
			if root := e.taskRootContext(t.ID); root != nil {
				e.startDeadlineCoordinator(root, t)
			}
		}
	}

	// Reconcile elastic worker pool if running.
	e.ReconcileTaskWorkers(t)

	// Respect user pause strictly: never wake or mutate paused tasks!
	if lc.Paused || lc.Queued || isTerminalStatus(lc.Status) || e.IsPaused(t.ID) {
		return
	}
	if ph := e.PlannerHealth(t.ID); ph.State == PlannerHealthWaitingBudget {
		if eff.UsageError == "" && (eff.TaskTokenBudget == 0 || settled < eff.TaskTokenBudget) {
			e.SetPlannerHealth(t.ID, PlannerHealthReady, "", time.Time{}, 0)
			t.Notify()
		}
	} else {
		t.Notify()
	}
}

func (e *Engine) OnGlobalBudgetUpdated() {
	if e == nil || e.m == nil {
		return
	}
	e.budgetConfigMu.Lock()
	e.budgetConfigAt = time.Time{}
	e.budgetConfigGeneration++
	e.budgetConfigMu.Unlock()
	for _, t := range e.m.List() {
		e.OnTaskBudgetUpdated(t)
	}
}

func (e *Engine) ReconcileTaskWorkers(t *Task) {
	if e != nil && t != nil {
		e.reconcileTaskWorkersLive(t)
	}
}

// --- HTTP Handlers: GET & PATCH /api/tasks/{id}/budget ---

func (s *Server) getTaskBudget(w http.ResponseWriter, r *http.Request) {
	t, ok := s.m.Task(r.PathValue("id"))
	if !ok {
		writeErr(w, 404, "task not found")
		return
	}
	writeJSON(w, 200, s.engine.ResolveTaskBudget(t))
}

func (s *Server) patchTaskBudget(w http.ResponseWriter, r *http.Request) {
	t, ok := s.m.Task(r.PathValue("id"))
	if !ok {
		writeErr(w, 404, "task not found")
		return
	}
	bodyBytes, err := readRequestBody(w, r, maxJSONBodyBytes)
	if err != nil {
		writeBodyDecodeError(w, err, err.Error())
		return
	}
	var rawPatch map[string]json.RawMessage
	if err := json.Unmarshal(bodyBytes, &rawPatch); err != nil {
		writeErr(w, 400, "bad json: "+err.Error())
		return
	}
	var patch TaskBudgetPatch
	if err := json.Unmarshal(bodyBytes, &patch); err != nil {
		writeErr(w, 400, "bad json: "+err.Error())
		return
	}
	updated, err := s.m.UpdateTaskBudgetOverrides(t.ID, rawPatch, patch)
	if err != nil {
		writeErr(w, 400, err.Error())
		return
	}
	if updated == nil {
		writeErr(w, 404, "task not found")
		return
	}
	s.engine.OnTaskBudgetUpdated(updated)
	// Ensure deadline coordinator uses server root context when newly enabled.
	if updated.timeoutSeconds() > 0 {
		s.engine.startDeadlineCoordinator(s.ctx, updated)
	}
	writeJSON(w, 200, s.engine.ResolveTaskBudget(updated))
}
