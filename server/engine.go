package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Alexander4731/Vestrail/agent"
	"github.com/Alexander4731/Vestrail/db"
	"github.com/Alexander4731/Vestrail/intercept"
	"github.com/Alexander4731/Vestrail/kernel"
	"github.com/Alexander4731/Vestrail/llmpool"
	"github.com/Autumn-27/norma/harness"
	"github.com/Autumn-27/norma/llm"
	"github.com/jackc/pgx/v5/pgconn"
)

// isFKViolation reports whether err is a Postgres foreign-key violation (SQLSTATE
// 23503) — e.g. an activity insert whose exploration_id has no parent row.
func isFKViolation(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23503"
}

// dropReason classifies why an activity write was dropped, so the log can be
// grouped/analysed by cause rather than by raw error text.
func dropReason(err error) string {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		switch pgErr.Code {
		case "23503":
			return "fk_violation(23503,父exploration不存在)"
		case "23505":
			return "unique_violation(23505)"
		default:
			return "pg_error(" + pgErr.Code + ")"
		}
	}
	return "write_error"
}

// bumpDrop increments and returns the running count of dropped (unpersistable)
// activity records for a task. Concurrent planner + worker emits race here, so the
// counter is an atomic behind sync.Map. The count in the log shows loss scale at a
// glance instead of forcing a grep-and-count.
func (e *Engine) bumpDrop(taskID string) int64 {
	v, _ := e.dropCnt.LoadOrStore(taskID, new(int64))
	return atomic.AddInt64(v.(*int64), 1)
}

// preview collapses newlines and trims s to a short rune-safe snippet for one-line
// log output (avoids dumping a multi-KB summary/detail into the log).
func preview(s string, n int) string {
	s = strings.ReplaceAll(s, "\r", " ")
	s = strings.ReplaceAll(s, "\n", " ")
	r := []rune(s)
	if len(r) > n {
		return string(r[:n]) + "…"
	}
	return string(r)
}

// model_error（provider/API 故障：LLM 层瞬时重试耗尽，或流已开始后中途断流）
// 收场的 work 不是「试过没做完」也不是真失败，而是外部抖动。默认把它当永久
// blocked 会白丢一条意图，所以这里对该终态额外重跑几次，每次之间退避一下，给
// provider 恢复的时间；重试期间若被暂停/终止/取消则立即让位给对应分支处理。
const (
	modelErrorRetries      = 2               // model_error 收场后额外重试的次数
	modelErrorRetryBackoff = 3 * time.Second // 每次重试前的退避
	workControlWaitTimeout = 30 * time.Second
)

var errWorkControlConflict = errors.New("work control conflict")

// retryableWorkerModelError excludes errors already handled by the task router.
// In particular, a quota error after partial streaming advances the task cursor
// for the next LLM call but must not replay this whole intent on the backup.
func retryableWorkerModelError(reason harness.TerminalReason, err error) bool {
	return reason == harness.ReasonModelError && !isNoWorkerReplayError(err) && isRetryableStreamError(err)
}

// Engine drives the event-driven exploration loop with real LLM agents
// (docs §4.3/§4.4): on asset/exploration-graph change (debounced) it wakes the
// planner, which reads the route, queries assets, judges goals and emits intents;
// N concurrent work agents claim intents and execute them. There is no
// simulation mode — an LLM provider is required. The planner/worker can be
// (re)installed at runtime (LLM configured from the UI); the loops always run
// but idle until an LLM is set.
type Engine struct {
	laneBusy         sync.Map // laneKey -> intent id
	channelPool      *channelPoolTracker
	resources        *intentResourceTracker
	recoverExecution func(context.Context, *Task)
	modelRetryNotice func(taskID, agentKey, stage string, failures int, delay time.Duration)
	phases           sync.Map
	stopping         bool // guarded by deleteMu
	m                *Manager
	debounce         time.Duration

	bc *Broadcaster // live activity pub/sub (SSE)

	started  sync.Map // taskID -> bool, so Run is idempotent per task
	lastAct  sync.Map // taskID -> int64 unix, last planner/worker activity (heartbeat)
	llmCalls sync.Map // taskID -> *int64, actual planner/worker/main-agent LLM calls
	paused   sync.Map // taskID -> bool, user-paused (planner + workers idle but loops alive)
	deleting sync.Map // taskID -> bool, delete barrier (no new task-owned writes)
	dropCnt  sync.Map // taskID -> *int64, running count of dropped (unpersistable) activity records

	// deleteMu makes installing the delete barrier atomic with registering a new
	// task operation. Once BeginDelete returns, every admitted writer is reflected
	// in inflight and every later writer is rejected.
	deleteMu sync.RWMutex

	// Every long-lived task goroutine (planner, workers and deadline coordinator)
	// runs under one task-scoped context. Successful deletion cancels that context,
	// waits for all goroutines, then releases every task-level Engine reference.
	runtimeMu sync.Mutex
	runtimes  map[string]*taskRuntime
	baseCtx   context.Context

	// per-task execution context: each planner.Plan / worker.Execute runs under it,
	// so pausing can CANCEL an in-flight run (not just skip the next one). Recreated
	// on resume since cancelling is one-shot. Every cancellation carries a named
	// cause so the activity trace can identify the initiating control path.
	execMu      sync.Mutex
	execCancel  map[string]context.CancelCauseFunc
	execCtx     map[string]context.Context
	adHocCancel map[string]context.CancelCauseFunc
	adHocCtx    map[string]context.Context

	// Per-work control lets the planner kill a worker and lets the UI pause/cancel
	// one intent without pausing the whole task. The done channel closes only after
	// runWorkerStep has stopped writing and committed its final state.
	workMu sync.Mutex
	work   map[int64]*workExecution

	// Per-worker high-risk approval pause state: tracks workers suspended in
	// HandleAsk without pausing the task or sibling workers.
	approvalMu     sync.Mutex
	approvalPaused map[int64]ApprovalPausedWorker

	plannerRound           sync.Map // taskID -> int, planner round counter (for UI round separators)
	plannerHealth          sync.Map // taskID -> PlannerHealthSnapshot
	budgetConfigMu         sync.Mutex
	budgetConfigIO         ioSequence
	budgetConfigGeneration uint64
	budgetConfigAt         time.Time
	budgetConfig           globalBudgetSnapshot
	workerSettle           sync.Map // intentID -> workerSettleEntry (graceful wrap-up on task token cap)
	workerPools            sync.Map // taskID -> *taskWorkerPool (elastic live worker pool)
	llmRecoveryGen         atomic.Uint64

	// 任务级超时(见 docs/任务级超时与收尾设计.md):
	settling      sync.Map // taskID -> bool, 任务已进入收尾时序(停止派/领新意图)
	deadline      sync.Map // taskID -> int64 unix, 绝对截止时刻(首次运行时盖章;0/缺省=不限)
	stamped       sync.Map // taskID -> bool, first_run_at 是否已盖章(本进程内只盖一次)
	adHocInflight sync.Map // independent operator runs; included in deletion and shutdown
	inflight      sync.Map // taskID -> *int64, 在跑的 planner.Plan + worker.Execute 计数(用于 drain)
	runDeadlines  sync.Map // *activeRunDeadline -> time.Time, current run's configured hard deadline
	coordStarted  sync.Map // taskID -> bool, deadline 协调器是否已启动(Run/reload 去重)

	// resolve returns a task's dedicated planner/worker (wired by the server as the
	// authoritative task-router). nil,nil means this task is deliberately unavailable
	// (for example an exhausted failover chain) — there is no global-pair fallback.
	resolve              func(t *Task) (*agent.Planner, *agent.Worker)
	resolveAuthoritative bool
	// readiness reports whether a global LLM provider is configured — the signal behind
	// Ready()/the llm_configured indicator. Wired once at startup; nil → not ready.
	readiness func() bool
}

type taskRuntime struct {
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

type workExecution struct {
	waitingOperator bool
	taskID          string
	startedAt       time.Time
	lastPatrol      time.Time
	guard           *workerFailureGuard
	closing         bool
	cancel          context.CancelCauseFunc
	done            chan error
	action          string // user action: pause | cancel
	settling        bool
	steering        []*chatInput
}

// nextPlannerRound returns the next planner round number for a task (1-based).
func (e *Engine) nextPlannerRound(taskID string) int {
	v, _ := e.plannerRound.LoadOrStore(taskID, 0)
	n := v.(int) + 1
	e.plannerRound.Store(taskID, n)
	return n
}

// SetPlannerHealth updates the live planner health view for taskID.
func (e *Engine) SetPlannerHealth(taskID, state, reason string, retryAt time.Time, failures int) {
	if taskID == "" {
		return
	}
	var retryUnix int64
	if !retryAt.IsZero() {
		retryUnix = retryAt.Unix()
	}
	e.plannerHealth.Store(taskID, PlannerHealthSnapshot{
		State:       state,
		Reason:      strings.TrimSpace(reason),
		RetryAtUnix: retryUnix,
		Failures:    failures,
	})
}

// PlannerHealth returns the current planner health snapshot for taskID.
func (e *Engine) PlannerHealth(taskID string) PlannerHealthSnapshot {
	if v, ok := e.plannerHealth.Load(taskID); ok {
		return v.(PlannerHealthSnapshot)
	}
	return PlannerHealthSnapshot{State: PlannerHealthReady}
}

// NotifyLLMRecovered bumps the global LLM recovery generation so any planner
// waiting on model cooldown or needs_configuration wakes up immediately without
// waiting for its timer. User-paused and terminal tasks stay untouched.
func (e *Engine) NotifyLLMRecovered() {
	e.llmRecoveryGen.Add(1)
	if e.m == nil {
		return
	}
	for _, task := range e.m.List() {
		lc := task.lifecycleSnapshot()
		if lc.Paused || lc.Queued || isTerminalStatus(lc.Status) || e.IsPaused(task.ID) {
			continue
		}
		task.Notify()
	}
}

// Pause stops a task: marks it paused AND cancels any in-flight planner/worker run
// for it (a long worker.Execute would otherwise keep going until it finishes).
func (e *Engine) Pause(taskID string, cause error) {
	e.paused.Store(taskID, true)
	e.resources.forgetWaitingTask(taskID)
	e.cancelExec(taskID, cause)
}

// BeginDelete installs an execution barrier before task data/files are removed.
// The temporary pause is not a user pause. The server serializes this transition
// with lifecycle admission and tells AbortDelete whether the persisted task is
// paused/queued if cleanup fails.
func (e *Engine) BeginDelete(taskID string) bool {
	e.deleteMu.Lock()
	if _, loaded := e.deleting.LoadOrStore(taskID, true); loaded {
		e.deleteMu.Unlock()
		return false
	}
	e.paused.Store(taskID, true)
	e.deleteMu.Unlock()
	e.cancelExec(taskID, agent.AbortTaskDeleted)
	e.cancelAdHoc(taskID, agent.AbortTaskDeleted)
	e.resources.forgetWaitingTask(taskID)
	return true
}

func (e *Engine) AbortDelete(taskID string, keepPaused bool) {
	e.deleteMu.Lock()
	if !e.IsDeleting(taskID) {
		e.deleteMu.Unlock()
		return
	}
	e.deleting.Delete(taskID)
	if !keepPaused {
		e.paused.Delete(taskID)
	}
	e.deleteMu.Unlock()
	if !keepPaused && e.m != nil {
		if t, ok := e.m.Task(taskID); ok {
			t.Notify()
		}
	}
}

func (e *Engine) IsDeleting(taskID string) bool {
	_, ok := e.deleting.Load(taskID)
	return ok
}

// registerTaskRoutines reserves count goroutines in the task runtime. Callers
// hold deleteMu for reading so StopTask cannot race WaitGroup.Add with Wait.
func (e *Engine) registerTaskRoutines(parent context.Context, taskID string, count int) *taskRuntime {
	e.runtimeMu.Lock()
	defer e.runtimeMu.Unlock()
	rt := e.runtimes[taskID]
	if rt == nil {
		base := e.baseCtx
		if base == nil {
			base = parent
		}
		if base == nil {
			base = context.Background()
		}
		ctx, cancel := context.WithCancel(base)
		rt = &taskRuntime{ctx: ctx, cancel: cancel}
		e.runtimes[taskID] = rt
	}
	rt.wg.Add(count)
	return rt
}

func (e *Engine) taskRootContext(taskID string) context.Context {
	e.runtimeMu.Lock()
	defer e.runtimeMu.Unlock()
	if rt := e.runtimes[taskID]; rt != nil && rt.ctx != nil {
		return rt.ctx
	}
	if e.baseCtx != nil {
		return e.baseCtx
	}
	return nil // no known owner yet; the server's caller must supply its root
}

func runTaskRoutine(rt *taskRuntime, fn func(context.Context)) {
	go func() {
		defer rt.wg.Done()
		fn(rt.ctx)
	}()
}

// StopTask permanently stops every long-lived goroutine and removes all Engine
// state for a successfully deleted task. The delete barrier remains installed
// until cleanup finishes, so no new task operation can race the teardown.
func (e *Engine) StopTask(taskID string) {
	defer e.resources.forgetWaitingTask(taskID)
	e.deleteMu.Lock()
	e.deleting.Store(taskID, true)
	e.deleteMu.Unlock()

	e.cancelExec(taskID, agent.AbortTaskDeleted)
	e.cancelAdHoc(taskID, agent.AbortTaskDeleted)
	e.runtimeMu.Lock()
	rt := e.runtimes[taskID]
	if rt != nil {
		rt.cancel()
	}
	e.runtimeMu.Unlock()
	if rt != nil {
		rt.wg.Wait()
	}

	e.execMu.Lock()
	if cancel := e.execCancel[taskID]; cancel != nil {
		cancel(agent.AbortTaskDeleted)
	}
	if cancel := e.adHocCancel[taskID]; cancel != nil {
		cancel(agent.AbortTaskDeleted)
	}
	delete(e.execCancel, taskID)
	delete(e.execCtx, taskID)
	delete(e.adHocCancel, taskID)
	delete(e.adHocCtx, taskID)
	e.execMu.Unlock()

	e.runtimeMu.Lock()
	if e.runtimes[taskID] == rt {
		delete(e.runtimes, taskID)
	}
	e.runtimeMu.Unlock()

	e.started.Delete(taskID)
	e.lastAct.Delete(taskID)
	e.llmCalls.Delete(taskID)
	e.phases.Delete(taskID)
	e.paused.Delete(taskID)
	e.laneBusy.Range(func(k, v any) bool {
		if k.(laneKey).taskID == taskID {
			e.laneBusy.Delete(k)
		}
		return true
	})
	e.dropCnt.Delete(taskID)
	e.plannerRound.Delete(taskID)
	e.plannerHealth.Delete(taskID)
	e.workerPools.Delete(taskID)
	e.settling.Delete(taskID)
	e.deadline.Delete(taskID)
	e.stamped.Delete(taskID)
	e.inflight.Delete(taskID)
	e.adHocInflight.Delete(taskID)
	e.coordStarted.Delete(taskID)
	e.deleteMu.Lock()
	e.deleting.Delete(taskID)
	e.deleteMu.Unlock()
}

// cancelExec cancels a task's current per-task exec context (any in-flight
// planner.Plan / worker.Execute), if present. Shared by Pause and the settle
// sequence's hard-drain backstop.
func (e *Engine) cancelExec(taskID string, cause error) {
	e.execMu.Lock()
	if cancel := e.execCancel[taskID]; cancel != nil {
		cancel(cause)
	}
	e.execMu.Unlock()
}

func (e *Engine) cancelAdHoc(taskID string, cause error) {
	e.execMu.Lock()
	if cancel := e.adHocCancel[taskID]; cancel != nil {
		cancel(cause)
	}
	e.execMu.Unlock()
}

// adHocContextFor returns a live execution context for a single MainAgent ad-hoc
// intent that is independent of task-level Pause/Done status and only cancels on
// task deletion or server shutdown (F23/F24).
func (e *Engine) adHocContextFor(parent context.Context, taskID string) context.Context {
	e.execMu.Lock()
	defer e.execMu.Unlock()
	if e.IsDeleting(taskID) {
		c, cancel := context.WithCancelCause(parent)
		cancel(agent.AbortTaskDeleted)
		return c
	}
	if c := e.adHocCtx[taskID]; c != nil && c.Err() == nil {
		return c
	}
	c, cancel := context.WithCancelCause(parent)
	if e.adHocCtx == nil {
		e.adHocCtx = map[string]context.Context{}
	}
	if e.adHocCancel == nil {
		e.adHocCancel = map[string]context.CancelCauseFunc{}
	}
	e.adHocCtx[taskID] = c
	e.adHocCancel[taskID] = cancel
	return c
}

// Resume un-pauses a task and nudges a fresh planning round. The next exec under
// it gets a fresh (uncancelled) context.
func (e *Engine) Resume(t *Task) {
	// BeginDelete owns the pause barrier once deletion starts. A concurrent
	// resume must never clear it and let a planner/worker re-enter while cleanup
	// is waiting for task operations to drain.
	if t == nil {
		return
	}
	e.deleteMu.RLock()
	defer e.deleteMu.RUnlock()
	if e.IsDeleting(t.ID) {
		return
	}
	e.paused.Delete(t.ID)
	t.Notify()
}

// execContextFor returns a live per-task context derived from parent, recreating
// it if a prior pause cancelled it.
func (e *Engine) execContextFor(parent context.Context, taskID string) context.Context {
	e.execMu.Lock()
	defer e.execMu.Unlock()
	if e.IsPaused(taskID) {
		// never hand out a live context while paused (guards the claim→Execute race)
		c, cancel := context.WithCancelCause(parent)
		cancel(agent.AbortPausedRaceGuard)
		return c
	}
	if c := e.execCtx[taskID]; c != nil && c.Err() == nil {
		return c
	}
	c, cancel := context.WithCancelCause(parent)
	e.execCtx[taskID] = c
	e.execCancel[taskID] = cancel
	return c
}

// IsPaused reports whether a task is user-paused.
func (e *Engine) IsPaused(taskID string) bool {
	v, ok := e.paused.Load(taskID)
	return ok && v.(bool)
}

// Started reports whether the engine loops are running for a task.
func (e *Engine) Started(taskID string) bool {
	_, ok := e.started.Load(taskID)
	return ok
}

// LastActivity returns the unix time of the last planner/worker activity for a
// task (0 if none yet).
func (e *Engine) LastActivity(taskID string) int64 {
	if v, ok := e.lastAct.Load(taskID); ok {
		return v.(int64)
	}
	return 0
}

// BeginLLMCall/EndLLMCall track actual provider calls separately from the
// scheduler's task-operation counter. A task can have live loops while all of
// them are waiting for a trigger; that state must remain idle in the UI.
func (e *Engine) BeginLLMCall(taskID string) {
	v, _ := e.llmCalls.LoadOrStore(taskID, new(int64))
	atomic.AddInt64(v.(*int64), 1)
}

func (e *Engine) EndLLMCall(taskID string) {
	if v, ok := e.llmCalls.Load(taskID); ok {
		p := v.(*int64)
		if atomic.AddInt64(p, -1) <= 0 {
			atomic.StoreInt64(p, 0)
		}
	}
}

func (e *Engine) ActiveLLMCalls(taskID string) int64 {
	if v, ok := e.llmCalls.Load(taskID); ok {
		return atomic.LoadInt64(v.(*int64))
	}
	return 0
}

func (e *Engine) touch(taskID string) { e.lastAct.Store(taskID, time.Now().Unix()) }

func NewEngine(m *Manager) *Engine {
	return newEngine(m, nil)
}

func newEngine(m *Manager, root context.Context) *Engine {
	return &Engine{m: m, baseCtx: root, debounce: 2500 * time.Millisecond, bc: NewBroadcaster(),
		channelPool: newChannelPoolTracker(),
		resources:   newIntentResourceTracker(),
		execCancel:  map[string]context.CancelCauseFunc{}, execCtx: map[string]context.Context{},
		adHocCancel: map[string]context.CancelCauseFunc{}, adHocCtx: map[string]context.Context{},
		work:     map[int64]*workExecution{},
		runtimes: map[string]*taskRuntime{}}
}

// registerWork records the cancel for the work currently running intentID.
func (e *Engine) registerWork(intentID int64, cancel context.CancelCauseFunc) {
	e.workMu.Lock()
	e.work[intentID] = &workExecution{cancel: cancel, done: make(chan error, 1)}
	e.workMu.Unlock()
}

// detachWork freezes the requested action after Execute returns. The handle stays
// registered until complete acknowledges the state write.
func (e *Engine) detachWork(intentID int64) (action string, complete func(error)) {
	e.workMu.Lock()
	run := e.work[intentID]
	if run != nil {
		run.settling = true
		run.steering = nil
		action = run.action
		run.cancel(agent.AbortWorkFinished) // release resources (no-op if already cancelled)
	}
	e.workMu.Unlock()
	if run == nil {
		return action, func(error) {}
	}
	return action, func(err error) {
		e.workMu.Lock()
		if e.work[intentID] == run {
			delete(e.work, intentID)
		}
		e.workMu.Unlock()
		run.done <- err
	}
}

// ControlWork requests a user-visible pause or cancellation and waits until the
// worker has fully stopped writing. Cancellation cleanup is performed by the API
// handler after this returns; pause state is committed by runWorkerStep itself.
func (e *Engine) ControlWork(ctx context.Context, intentID int64, action string) error {
	if action != "pause" && action != "cancel" {
		return fmt.Errorf("unsupported work action %q", action)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	e.workMu.Lock()
	run := e.work[intentID]
	if run == nil {
		e.workMu.Unlock()
		return fmt.Errorf("%w: 意图 %d 当前没有运行中的 work（可能已结束或未被领取）", errWorkControlConflict, intentID)
	}
	if run.settling {
		e.workMu.Unlock()
		return fmt.Errorf("%w: 意图 %d 正在提交最终状态", errWorkControlConflict, intentID)
	}
	if run.action != "" {
		e.workMu.Unlock()
		return fmt.Errorf("%w: 意图 %d 正在执行 %s 操作", errWorkControlConflict, intentID, run.action)
	}
	run.action = action
	done := run.done
	cause := error(agent.AbortWorkPausedByUser)
	if action == "cancel" {
		cause = agent.AbortWorkCancelledByUser
	}
	run.cancel(cause)
	e.workMu.Unlock()

	timer := time.NewTimer(workControlWaitTimeout)
	defer timer.Stop()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		e.releaseWorkControl(intentID, run, action)
		return fmt.Errorf("等待意图 %d %s 收尾: %w", intentID, action, ctx.Err())
	case <-timer.C:
		e.releaseWorkControl(intentID, run, action)
		return fmt.Errorf("等待意图 %d %s 收尾: %w", intentID, action, context.DeadlineExceeded)
	}
}

// releaseWorkControl drops only this caller's reservation after its wait is
// cancelled. The work context stays cancelled; runWorkerStep recognizes the
// named cancellation cause and settles the intent into the recoverable paused
// state even if the HTTP caller has gone away.
func (e *Engine) releaseWorkControl(intentID int64, run *workExecution, action string) {
	e.workMu.Lock()
	if current := e.work[intentID]; current == run && current.action == action {
		current.action = ""
	}
	e.workMu.Unlock()
}

func transitionIntentState(store *db.ExplorationStore, intentID int64, expected, state string) error {
	changed, err := store.CompareAndSetIntentState(intentID, expected, state)
	if err != nil {
		return err
	}
	if !changed {
		return fmt.Errorf("%w: 意图 %d 不再是 %s 状态", db.ErrIntentStateConflict, intentID, expected)
	}
	return nil
}

// SteerWork queues a mid-run course-correction for the work running intentID (the
// planner's steer_work tool). The worker delivers it before its next tool call and
// re-plans — no kill. Errors if no work is currently running that intent.
func (e *Engine) SteerWork(intentID int64, msg string) error {
	input, err := e.admitWorkSteer(intentID, msg)
	if err == nil {
		close(input.ready)
	}
	return err
}

func (e *Engine) admitWorkSteer(intentID int64, msg string) (*chatInput, error) {
	if strings.TrimSpace(msg) == "" {
		return nil, fmt.Errorf("纠偏消息不能为空")
	}
	e.workMu.Lock()
	defer e.workMu.Unlock()
	run := e.work[intentID]
	if run == nil || run.settling || run.closing || run.action != "" {
		return nil, fmt.Errorf("意图 %d 当前没有运行中的 work（可能已结束或未被领取）", intentID)
	}
	if len(run.steering) >= maxChatSteers {
		return nil, fmt.Errorf("纠偏队列已满")
	}
	input := &chatInput{message: msg, ready: make(chan struct{})}
	run.steering = append(run.steering, input)
	return input, nil
}

func (e *Engine) drainSteer(intentID int64) (string, bool) {
	return e.drainWorkSteer(intentID, false)
}

// Detach under workMu; wait for durable activity writes outside the lock.
func (e *Engine) drainWorkSteer(intentID int64, closing bool) (string, bool) {
	e.workMu.Lock()
	run := e.work[intentID]
	for {
		if run == nil || e.work[intentID] != run || run.settling {
			e.workMu.Unlock()
			return "", false
		}
		inputs := run.steering
		run.steering = nil
		if closing && len(inputs) == 0 {
			run.closing = true
		}
		e.workMu.Unlock()
		var messages []string
		for _, input := range inputs {
			<-input.ready
			if input.err == nil {
				messages = append(messages, input.message)
			}
		}
		message := strings.Join(messages, "\n\n")
		if message != "" || !closing || len(inputs) == 0 {
			return message, message != ""
		}
		// Failed writes cannot continue the worker. Recheck the mailbox and close
		// it atomically, or deliver an input admitted while persistence completed.
		e.workMu.Lock()
	}
}

// steerHooks wraps the guard's hook runner so the planner can steer a running work:
// before each tool call it drains a queued course-correction (if any) and blocks the
// call, handing the message back to the model — which re-plans its next step instead
// of running the tool. No queued message → the guard behaves exactly as before.
// 它同时负责「空转回合」的续跑，见 Stop。
type steerHooks struct {
	after    func()
	close    func() (string, bool)
	inner    harness.HookRunner
	drain    func() (string, bool)
	failures *workerFailureGuard
	// nudges 是本条意图已注入的空转续跑次数，上限 limit。指针:harness 持有的是
	// steerHooks 的值拷贝，计数必须共享同一份。
	nudges *atomic.Int64
	// limit 是空转续跑的次数上限，由 Engine.emptyTurnNudgeLimit() 从「空响应重试
	// 次数」解析而来。<=0 = 不介入(用户显式关掉了这层)。
	limit int
	// label 形如 "worker-1 · #42"，只用于日志。
	label string
}

// 空转回合(只有思考、既无正文也无工具调用)续跑次数的默认值，与 SDK 空响应重试的
// 内置默认(norma/llm/openai.go 的 emptyResponseRetries)保持一致——两层共用同一个
// 旋钮，不配置时的行为也该对齐。解析见 Engine.emptyTurnNudgeLimit。
//
// 注意这个数是「一条意图的总量」，不是「连续几次」:harness 自身的 stopHookActive
// 已经限死了连续空转只推一次——推完那一轮若还是空转，Stop 钩子不会再被调到，run 直接
// 收场;只有真正发生过一次工具回合，配额才刷新(norma/harness/query.go:534)。所以这个
// 闸挡的是「工具 → 空转 → 推 → 工具 → 空转」这种病态循环，别让它把意图预算耗光。
const defaultEmptyTurnNudges = 2

// emptyTurnNudge 是空转回合注入的续跑指令。
//
// 这种回合在 harness 眼里是一次自然结束(stop_reason=end_turn 且无 tool_use)，五层
// LLM 重试一层都不适用——它不是错误，是模型「想完了但没动手」。SDK 的空响应重试也
// 够不着:它以「有没有 yield 过事件」判空，而思考增量本身就是事件(norma/llm/openai.go
// 的 SEThinkingDelta)，所以 thinking-only 不算空。何况那层是原样重发整个 prompt，
// 对这种由上下文形状决定的空转，重发只会让模型再想一遍。这里换成追加一条指令，让它
// 带着已经产出的思考继续，输入变了才有理由给出不同的行为。
const emptyTurnNudge = "【空转提醒】你上一轮只输出了思考过程，既没有给出正文回复，也没有调用任何工具，" +
	"这一轮等于没有产出。请直接执行你刚才想好的下一步：要么调用工具，要么给出结论文字。不要重复思考。"

// isThinkingOnlyTurn reports whether the latest assistant turn produced neither
// text nor a tool call — i.e. the model spent the whole round thinking.
func isThinkingOnlyTurn(messages []llm.Message) bool {
	for i := len(messages) - 1; i >= 0; i-- {
		m := messages[i]
		if m.Role != llm.RoleAssistant {
			continue
		}
		return strings.TrimSpace(m.Text()) == "" && len(m.ToolUses()) == 0
	}
	return false
}

func rawToolInputFromCtx(ctx context.Context, fallback []byte) []byte {
	if input := intercept.RawToolInput(ctx); len(input) > 0 {
		return input
	}
	return fallback
}

func (h steerHooks) PreToolUse(ctx context.Context, name string, input []byte) (bool, string, []byte) {
	if h.drain != nil {
		if msg, ok := h.drain(); ok {
			return true, "【规划者实时纠偏】" + msg +
				"\n（这是规划者对本意图的即时指令；本次工具调用未执行，请据此调整下一步。若与你当前打算冲突，以此为准。）", nil
		}
	}
	var rollback func()
	if h.failures != nil {
		var blocked bool
		var reason string
		blocked, reason, rollback = h.failures.reserveBefore(name, rawToolInputFromCtx(ctx, input))
		if blocked {
			return true, reason, nil
		}
	}
	var updated []byte
	if h.inner != nil {
		blocked, reason, next := h.inner.PreToolUse(ctx, name, input)
		if blocked {
			if rollback != nil {
				rollback()
			}
			return true, reason, next
		}
		updated = next
	}
	return false, "", updated
}

func (h steerHooks) PostToolUse(ctx context.Context, name string, input, result []byte, isErr bool) {
	if h.after != nil {
		defer h.after()
	}
	if h.failures != nil {
		h.failures.after(name, input, isErr, result)
	}
	if h.inner != nil {
		h.inner.PostToolUse(ctx, name, input, result, isErr)
	}
}

// Stop 在 guard 原有语义之上补一层「空转回合」续跑:模型只输出了思考、既没给正文
// 也没调工具时，harness 会把它当成自然结束并以空 summary 收场(query.go 的
// ReasonCompleted + asst.Text())，一条本来还没做完的意图就这样断在半路。此时注入
// 一条续跑指令，让模型带着已有思考接着走。
func (h steerHooks) Stop(ctx context.Context, messages []llm.Message) (bool, []string, string) {
	if h.drain != nil {
		if message, ok := h.drain(); ok {
			return false, []string{"【实时纠偏】" + message}, ""
		}
	}

	var (
		prevent  bool
		blocking []string
		msg      string
	)
	if h.inner != nil {
		prevent, blocking, msg = h.inner.Stop(ctx, messages)
	}
	// inner 已经决定硬停、或已经要注入自己的续跑消息 → 尊重它，不再叠加。
	// limit<=0 = 用户把「空响应重试次数」配成了 -1，即显式关掉这层。
	if prevent || len(blocking) > 0 {
		return prevent, blocking, msg
	}
	closeTurn := func() (bool, []string, string) {
		if h.close != nil {
			if message, ok := h.close(); ok {
				return false, []string{"【实时纠偏】" + message}, ""
			}
		}
		return prevent, blocking, msg
	}
	if h.nudges == nil || h.limit <= 0 || !isThinkingOnlyTurn(messages) {
		return closeTurn()
	}
	n := h.nudges.Add(1)
	if n > int64(h.limit) {
		log.Printf("[work %s] 空转回合(仅思考、无正文无工具)已达续跑上限 %d，放行收场", h.label, h.limit)
		return closeTurn()
	}
	log.Printf("[work %s] 空转回合(仅思考、无正文无工具)，注入续跑指令 (%d/%d)", h.label, n, h.limit)
	return false, []string{emptyTurnNudge}, ""
}

// KillWork cancels the in-flight work running intentID (planner's kill_work tool).
// The work's agent-core session honors ctx cancellation and aborts promptly.
func (e *Engine) KillWork(intentID int64) error {
	e.workMu.Lock()
	run := e.work[intentID]
	e.workMu.Unlock()
	if run == nil {
		return fmt.Errorf("意图 %d 当前没有运行中的 work（可能已结束或未被领取）", intentID)
	}
	run.cancel(agent.AbortKilledByPlanner)
	return nil
}

// Broadcaster exposes the engine's live activity pub/sub (used by the SSE handler).
func (e *Engine) Broadcaster() *Broadcaster { return e.bc }

// emitActivity persists one captured step AND fans it out to live subscribers,
// from a single point so storage and the SSE stream never diverge.
func (e *Engine) emitActivity(t *Task, r db.Activity) db.Activity {
	finish, _ := t.activityIO.enter(context.Background())
	defer finish()
	id, err := e.appendActivity(t, r)
	if err != nil {
		// NO LONGER SILENT: dropping a record breaks command↔result pairing in the
		// trace — a tool_use whose tool_result was lost shows as "执行中" forever, and
		// a lost 'result'/'round' record leaves the session with no summary ("无总结").
		// Everything needed to分析根因 goes into ONE error-level line: reason class,
		// summary preview, running drop count for this task, and — on the FK case — a
		// live probe of WHY the parent exploration is unreachable.
		n := e.bumpDrop(t.ID)
		diag := ""
		// On the FK-parent failure (23503) probe the live DB so the log records WHY the
		// exploration is unreachable (row gone / wrong expID) instead of just that it is.
		if isFKViolation(err) {
			storeID := t.Store.ID()
			if exists, refs, maxID, dErr := e.m.pg.ExplorationDiag(storeID); dErr != nil {
				diag = fmt.Sprintf(" | FK诊断查询失败(store.expID=%d task.ExpID=%d): %v", storeID, t.ExpID, dErr)
			} else {
				diag = fmt.Sprintf(" | FK诊断: store.expID=%d task.ExpID=%d exploration存在=%v 引用它的task数=%d MAX(exploration.id)=%d",
					storeID, t.ExpID, exists, refs, maxID)
			}
		}
		log.Printf("[activity] task %s 丢弃活动记录(该任务累计第 %d 条) worker=%s kind=%s tool=%s tuid=%s reason=%s summary=%q: %v%s",
			t.ID, n, r.Worker, r.Kind, r.Tool, r.ToolUseID, dropReason(err), preview(r.Summary, 80), err, diag)
		e.touch(t.ID)
		return r
	}
	r.ID = id
	if r.CreatedAt.IsZero() {
		r.CreatedAt = time.Now()
	}
	e.bc.Publish(t.ID, r)
	e.touch(t.ID)
	return r
}

// appendActivity persists one activity row, retrying briefly on write failure.
// Concurrent planner + worker inserts into the same exploration's activity log
// occasionally fail; a couple of quick retries recover most. Crucially, every
// failure is now LOGGED (it used to be swallowed by an `if err == nil`), so the
// underlying DB error is finally visible for diagnosis.
func (e *Engine) appendActivity(t *Task, r db.Activity) (int64, error) {
	var id int64
	var err error
	for attempt := 1; attempt <= 3; attempt++ {
		if id, err = t.Store.AppendActivity(r); err == nil {
			if attempt > 1 {
				log.Printf("[activity] task %s 写入第 %d 次重试成功 (worker=%s kind=%s tool=%s)",
					t.ID, attempt, r.Worker, r.Kind, r.Tool)
			}
			return id, nil
		}
		log.Printf("[activity] task %s 写入失败 (第 %d/3 次, worker=%s kind=%s tool=%s expID=%d): %v",
			t.ID, attempt, r.Worker, r.Kind, r.Tool, t.Store.ID(), err)
		time.Sleep(time.Duration(attempt) * 25 * time.Millisecond)
	}
	return 0, err
}

// SetReadiness wires the global "an LLM provider is configured" predicate (read by
// Ready() / the llm_configured indicator). Called once at startup.
func (e *Engine) SetReadiness(fn func() bool) { e.readiness = fn }

// SetAgentResolver installs a per-task planner/worker resolver (wired by the server).
// Called once at startup before any task loop runs, so no lock is needed on reads.
func (e *Engine) SetAgentResolver(fn func(t *Task) (*agent.Planner, *agent.Worker)) {
	e.resolve = fn
	e.resolveAuthoritative = false
}

// SetAuthoritativeAgentResolver installs a resolver whose nil result must not
// fall through to the global provider. Task-level failover chains use this so a
// fully exhausted chain cannot silently bypass its configured boundary.
func (e *Engine) SetAuthoritativeAgentResolver(fn func(t *Task) (*agent.Planner, *agent.Worker)) {
	e.resolve = fn
	e.resolveAuthoritative = true
}

// snapshotFor returns the planner/worker a task should run on, from the task-router
// resolver. nil,nil means the task is deliberately unavailable (e.g. an exhausted
// failover chain); there is no global-pair fallback.
func (e *Engine) snapshotFor(t *Task) (*agent.Planner, *agent.Worker) {
	if e.resolve != nil {
		p, w := e.resolve(t)
		if (p != nil && w != nil) || e.resolveAuthoritative {
			return p, w
		}
	}
	return nil, nil
}

// Ready reports whether a global LLM provider is configured (via the readiness
// predicate wired at startup).
func (e *Engine) Ready() bool {
	return e.readiness != nil && e.readiness()
}

// ReadyFor reports whether a specific task can resolve a planner/worker pair.
// An explicit task profile chain can be runnable even when no global default
// provider is configured, so task status must not rely on Ready alone.
func (e *Engine) ReadyFor(t *Task) bool {
	p, w := e.snapshotFor(t)
	return p != nil && w != nil
}

// Run starts the planner loop + N worker loops for a task. The loops always run
// but no-op until an LLM is configured (so a task created while idle picks up
// automatically once LLM is set from the UI).
func (e *Engine) Run(ctx context.Context, t *Task) {
	e.deleteMu.RLock()
	if e.stopping || ctx.Err() != nil || e.IsDeleting(t.ID) {
		e.deleteMu.RUnlock()
		return
	}
	if _, loaded := e.started.LoadOrStore(t.ID, true); loaded {
		e.deleteMu.RUnlock()
		e.reconcileTaskWorkersLive(t)
		t.Notify() // already running — reconcile pool & nudge a planning round
		return
	}
	rt := e.registerTaskRoutines(ctx, t.ID, 2)
	e.deleteMu.RUnlock()
	e.touch(t.ID)
	runTaskRoutine(rt, func(loopCtx context.Context) { e.plannerLoop(loopCtx, t) })
	runTaskRoutine(rt, func(loopCtx context.Context) { e.executionRecoveryLoop(loopCtx, t) })
	e.reconcileTaskWorkersLive(t)
	e.startDeadlineCoordinator(ctx, t) // 任务级超时定时器(仅 timeout>0;去重)
	// 仅在「完全没有活动意图(open+running)」时才 kick 首轮规划。带种子意图的任务:种子已
	// 是 open,或已被上面刚起的 worker 抢先 claim 成 running——两种都算「有活干」,一律跳过
	// 首轮 planner,worker 直接领种子意图开跑,跑完由 NotifyDone/心跳唤醒 planner。
	// ⚠️ 不能用 Frontier(只数 open):worker 领取(open→running)与本检查存在竞态,会误 kick。
	// 重启自动恢复时也可能只剩 running 意图,同样应跳过。
	if has, _ := t.Store.HasActiveIntent(); !has {
		t.Notify() // kick the first planning round (acted on once LLM is ready)
	}
}

// plannerHeartbeatInterval 解析任务的 planner 心跳间隔。db.CreateTask 已归一
// 默认 180 秒，下限 60 秒；异常检查由独立巡检器负责。
func plannerHeartbeatInterval(t *Task) time.Duration {
	sec := t.PlanHeartbeatSeconds
	if sec <= 0 {
		sec = db.DefaultPlanHeartbeatSeconds
	}
	if sec < db.MinPlanHeartbeatSeconds {
		sec = db.MinPlanHeartbeatSeconds
	}
	return time.Duration(sec) * time.Second
}

// resetPlannerTimer 安全重臂一个可能已触发的 Timer(标准 Stop→drain→Reset 模式)。
func resetPlannerTimer(timer *time.Timer, d time.Duration) {
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
	timer.Reset(d)
}

// onlyDoneTriggers reports whether every pending trigger is an ordinary worker
// completion ("done"). Findings, goal/hint edits, cancellations, or bare wakes
// always return false so high-priority events bypass coalescing immediately.
func onlyDoneTriggers(evs []agent.TriggerEvent) bool {
	if len(evs) == 0 {
		return false
	}
	for _, ev := range evs {
		if ev.Kind != "done" {
			return false
		}
	}
	return true
}

const plannerSaturatedCooldown = 45 * time.Second

func (e *Engine) plannerLoop(ctx context.Context, t *Task) {
	patrolCtx, stopPatrol := context.WithCancel(ctx)
	patrolDone := make(chan struct{})
	go func() { defer close(patrolDone); e.plannerPatrolLoop(patrolCtx, t) }()
	defer func() { stopPatrol(); <-patrolDone }()
	defer e.resources.forgetWaitingTask(t.ID)
	var previousPlanner *agent.Planner
	defer func() {
		if previousPlanner != nil {
			previousPlanner.CloseEpoch(t.Store.ID())
		}
	}()
	interval := plannerHeartbeatInterval(t)
	// 心跳定时器在 loop 入口臂 = 从任务 start 计时:即使是跳过首轮 planner 的 seed 任务
	// (Run 里 frontier 非空不 kick 首轮)、这里一直阻塞,心跳也会在「任务 start + interval」
	// 触发第一轮规划。之后每次唤醒(边沿/心跳)都重臂 = 距上次任意规划触发的时长。
	heartbeat := time.NewTimer(interval)
	defer heartbeat.Stop()
	nextRound := interval
	timerSrc, nextTimerSrc := "heartbeat", "heartbeat"
	failures, emptyRounds := 0, 0
	var retryAt time.Time
	var lastPlanAt time.Time
	var lastRetryNotice time.Time
	var lastGraphState string
	seenRecoveryGen := e.llmRecoveryGen.Load()
	configurationBlocked := false
	endBackoff := func() {}
	defer func() { endBackoff() }()

	// runRound 跑一轮规划(含 debounce 合并 + 各 guard)。src 仅用于日志区分触发来源。
	runRound := func(src string) {
		nextRound = interval
		nextTimerSrc = "heartbeat"
		if curGen := e.llmRecoveryGen.Load(); curGen != seenRecoveryGen {
			seenRecoveryGen = curGen
			retryAt = time.Time{}
			failures = 0
			configurationBlocked = false
		}
		if configurationBlocked {
			nextTimerSrc = "needs_config"
			return // graph events do not repair a credential/configuration failure
		}
		if wait := time.Until(retryAt); wait > 0 && !e.IsPaused(t.ID) {
			nextTimerSrc = "backoff"
			nextRound = wait // ordinary notifications cannot bypass active provider cooldown
			return
		}
		endBackoff()
		endBackoff = func() {}
		retryAt = time.Time{}
		// debounce: coalesce a burst of changes into one planning round
		timer := time.NewTimer(e.debounce)
	drain:
		for {
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-t.notify:
			case <-timer.C:
				break drain
			}
		}
		planner, _ := e.snapshotFor(t)
		if planner != previousPlanner {
			if previousPlanner != nil {
				previousPlanner.CloseEpoch(t.Store.ID())
			}
			previousPlanner = planner
		}
		if planner == nil {
			if !e.IsPaused(t.ID) && !isTerminalStatus(t.lifecycleSnapshot().Status) {
				reason := "当前任务暂无可用 LLM 模型配置，等待模型恢复；在跑执行与结果写回继续运行"
				if llmSt := t.llmStateSnapshot(); llmSt.FailoverReason != "" {
					reason = llmSt.FailoverReason
				}
				e.SetPlannerHealth(t.ID, PlannerHealthNeedsConfig, preview(reason, 200), time.Time{}, failures)
			}
			nextTimerSrc = "readiness"
			nextRound = 2 * time.Second
			return // recheck readiness without waiting the ten-minute heartbeat
		}
		if e.IsPaused(t.ID) {
			failures, emptyRounds = 0, 0
			return // user-paused: don't plan
		}
		if e.IsDeleting(t.ID) {
			return
		}
		// terminal task (goals all met → done, or failed): the run is over. A
		// resume/nudge — e.g. auto-resume of the active task on restart — must NOT
		// re-plan (it would burn an LLM round and re-confirm a settled result).
		if isTerminalStatus(t.lifecycleSnapshot().Status) {
			return
		}
		// 任务级超时收尾中:丢弃普通唤醒——worker 收尾写回、Resume 的 Notify 都不再
		// 触发常规规划轮;终局那一轮由协调器(settleTask)直接驱动,不走这里。
		if e.isSettling(t.ID) {
			return
		}
		graphState, graphErr := t.Store.GraphProgress()
		if graphErr != nil {
			nextRound, nextTimerSrc = 5*time.Second, "retry"
			return
		}
		if src == "heartbeat" && !lastPlanAt.IsZero() && graphState == lastGraphState {
			pending, pendingErr := t.Store.IntentsInState("running")
			if pendingErr == nil && (len(pending) == 0 || time.Since(lastPlanAt) < interval) {
				return
			}
		}
		// goalless（人工直投）分支：任务已无 open 目标时 planner 不跑——跑了会重判
		// met→cancelExec 杀掉用户经主 agent 直投的意图。是否结束改由 frontier 决定：
		// 还有 open/running 意图 → 保持 running、静默等待；意图已全部跑干 → 落 done。
		// 整段纯 Go、不触发任何 LLM 调用，也不打规划轮 marker。
		if open, err := t.Store.HasOpenGoal(); err == nil && !open {
			t.drainTriggers() // 丢弃累积的 done/finding 触发，避免 goalless 长会话里无界增长
			if active, err := t.Store.HasPendingIntent(); err == nil && !active {
				// frontier 抽干且无在跑意图 → 收尾。用 Guarded 版做 CAS，避免踩到并发的
				// pause/delete/超时收尾的状态转换。
				if won, err := e.m.SetTaskStatusGuarded(t.ID, "done"); err != nil {
					log.Printf("[goalless] task %s 收尾落 done 失败: %v", t.ID, err)
				} else if won {
					e.resources.forgetWaitingTask(t.ID)
					e.emitActivity(t, db.Activity{Worker: "system", Kind: "text",
						Summary: "目标已全部达成，直投意图已执行完毕，任务结束"})
				}
			}
			return // goalless 分支永不进入 planner.Plan
		}
		// Pure-Go planner coalescing gate: when only ordinary worker completions
		// arrived recently and the frontier still has enough open intents to keep
		// every worker slot busy, defer the LLM planning round until either the
		// cooldown elapses, the frontier dips below the worker count, or a high-
		// priority event (finding / goal / hint / cancel) arrives. Bypassed when
		// e.debounce < 500ms (fast unit tests).
		if src == "edge" && e.debounce >= 500*time.Millisecond && !lastPlanAt.IsZero() {
			if rem := plannerSaturatedCooldown - time.Since(lastPlanAt); rem > 0 && onlyDoneTriggers(t.peekTriggers()) {
				wp := e.WorkerPoolStatus(t)
				if wp.ClaimableReady >= wp.Desired {
					nextTimerSrc = "cooldown"
					if rem < nextRound {
						nextRound = rem
					}
					log.Printf("[planner] task %s 就绪队列已饱和(claimable=%d>=desired=%d)，合并普通 done 触发，%s 后统一规划",
						t.ID, wp.ClaimableReady, wp.Desired, rem.Round(time.Second))
					return
				}
			}
		}
		if !e.beginTaskOperation(t.ID) {
			return
		}
		defer e.decInflight(t.ID)
		e.stampFirstRun(t) // 首次真正规划 → 盖 first_run_at + 算 deadline(仅带 timeout 的任务)
		e.touch(t.ID)
		emit := func(r db.Activity) { e.emitActivity(t, r) }
		ectx := e.clockCtx(e.execContextFor(ctx, t.ID), t, false) // cancellable by Pause; 带任务 deadline
		ectx = agent.WithLiveBudget(ectx, func() agent.LiveBudgetConfig {
			eff := e.resolveTaskBudgetConfig(t)
			return agent.LiveBudgetConfig{
				MaxTurns:   eff.PlannerMaxTurns,
				RunTimeout: time.Duration(eff.PlannerRunSeconds) * time.Second,
				TaskClock:  agent.TaskClock{DeadlineUnix: e.taskDeadline(t)},
			}
		})
		ectx, releaseBudget := e.observeRunBudget(ectx, t.ID)
		defer releaseBudget()
		if ectx.Err() != nil || e.IsDeleting(t.ID) {
			return
		}
		log.Printf("[planner] task %s 规划中…(%s 触发)", t.ID, src)
		// round marker: each Plan() is one planner round; emit a boundary so the
		// UI can separate rounds in the transcript (kind='round').
		e.emitActivity(t, db.Activity{Worker: "planner", Kind: "round",
			Summary: fmt.Sprintf("第 %d 轮规划", e.nextPlannerRound(t.ID))})
		// 2PC trigger snapshot: peek triggers with sequence cursor before Plan();
		// only ack up to trigCursor once Plan() completes cleanly so LLM failures
		// never lose worker done/finding triggers and mid-round arrivals stay queued.
		ectx = agent.WithOperatorRequester(ectx, e.operatorRequester(t, 0))
		ectx = agent.WithWorkerHealth(ectx, func() string { return e.renderWorkerHealth(t.ID) })
		triggers, trigCursor, triggerErr := t.readTriggerSnapshot()
		if triggerErr != nil {
			log.Printf("[planner] task %s trigger snapshot unavailable: %v", t.ID, triggerErr)
			nextRound, nextTimerSrc = 5*time.Second, "retry"
			return
		}
		taskIDInt, _ := strconv.ParseInt(t.ID, 10, 64)
		before, progressErr := t.Store.GraphProgress()
		if progressErr != nil {
			nextRound, nextTimerSrc = 5*time.Second, "retry"
			return
		}
		e.SetPlannerHealth(t.ID, PlannerHealthPlanning, "", time.Time{}, failures)
		met, reason, err := planner.Plan(ectx, taskIDInt, e.m.assets, t.Store, t.lifecycleSnapshot().Goal, triggers, emit)
		lastPlanAt = time.Now()
		if err == nil {
			t.ackTriggers(trigCursor)
			lastGraphState = graphState
		}
		if err == nil && met {
			verified, verifyErr := t.Store.AllGoalsMet()
			if verifyErr != nil {
				nextRound, nextTimerSrc = 5*time.Second, "retry"
				return
			}
			met = verified
		}
		switch {
		case err != nil && ectx.Err() == nil && isTaskTokenBudgetError(err):
			// Task fresh-token budget reached: stay in waiting_budget without pausing task
			// or losing triggers (2PC keeps triggers queued until operator raises budget).
			eff := e.ResolveTaskBudget(t)
			e.SetPlannerHealth(t.ID, PlannerHealthWaitingBudget, preview(err.Error(), 200), time.Time{}, 0)
			e.emitActivity(t, db.Activity{Worker: "system", Kind: "text",
				Summary: fmt.Sprintf("任务实际消耗 Token 已达预算上限（%d / %d），规划器进入等待预算状态；在跑意图写回收尾不受影响，调高预算后自动续跑", eff.TaskFreshUsed, eff.TaskTokenBudget)})
			failures = 0
			nextRound = 30 * time.Second
			nextTimerSrc = "waiting_budget"
		case err != nil && ectx.Err() == nil && (errors.Is(err, agent.ErrLocalRunBudgetExceeded) || errors.Is(err, agent.AbortRunHardTimeout)):
			// A partial round does not acknowledge its input batch. Idempotent graph
			// writes allow the next round to finish processing the same triggers.
			e.SetPlannerHealth(t.ID, PlannerHealthReady, "", time.Time{}, 0)
			log.Printf("[planner] task %s 本轮规划到达本地预算上限，等待下一次触发: %v", t.ID, err)
			failures = 0
		case err != nil && ectx.Err() == nil:
			log.Printf("[planner] task %s 规划出错: %v", t.ID, err)
			if policy := e.automaticRetryPolicy(ectx, t.ID); policy != nil {
				failures++
				if !policy.Enabled || automaticRetryFinished(err) || (policy.Attempts > 0 && failures > policy.Attempts) {
					configurationBlocked = true
					nextTimerSrc = "needs_config"
					e.SetPlannerHealth(t.ID, PlannerHealthNeedsConfig, "模型调用未恢复，请检查模型或重试配置", time.Time{}, failures)
					if policy.Notify && !automaticRetryFinished(err) {
						e.emitModelRetryNotice(t.ID, "planner", "exhausted", failures, 0)
					}
					return
				}
				nextRound = time.Duration(policy.IntervalMS) * time.Millisecond
				nextTimerSrc = "backoff"
				retryAt = time.Now().Add(nextRound)
				e.SetPlannerHealth(t.ID, PlannerHealthWaitingModel, "模型调用失败，等待自动重试", retryAt, failures)
				endBackoff = intercept.BeginPhase(ectx, "backoff")
				if policy.Notify && (lastRetryNotice.IsZero() || time.Since(lastRetryNotice) >= time.Duration(policy.NotifyIntervalMS)*time.Millisecond) {
					e.emitModelRetryNotice(t.ID, "planner", "retrying", failures, nextRound)
					lastRetryNotice = time.Now()
				}
				return
			}
			failures = min(failures+1, 6)
			if retryablePlannerModelError(err) {
				nextRound = plannerModelBackoff(failures)
				var cooling *llmpool.CoolingError
				if errors.As(err, &cooling) {
					nextRound = max(nextRound, time.Until(cooling.RetryAt))
				}
				nextTimerSrc = "backoff"
				retryAt = time.Now().Add(nextRound)
				e.SetPlannerHealth(t.ID, PlannerHealthWaitingModel, preview(err.Error(), 200), retryAt, failures)
				endBackoff = intercept.BeginPhase(ectx, "backoff")
				e.emitActivity(t, db.Activity{Worker: "system", Kind: "text",
					Summary: fmt.Sprintf("规划模型暂时不可用，%s 后自动重试；现有执行和结果写回继续运行", nextRound)})
			} else if needsConfigurationPlannerError(err) {
				// Isolate control-plane LLM configuration/quota errors from data-plane workers:
				// NEVER call pauseForInput (which kills running workers and sets paused=true).
				configurationBlocked = true
				nextRound = interval
				nextTimerSrc = "needs_config"
				retryAt = time.Time{}
				e.SetPlannerHealth(t.ID, PlannerHealthNeedsConfig, preview(err.Error(), 200), retryAt, failures)
				endBackoff = intercept.BeginPhase(ectx, "backoff")
				e.emitActivity(t, db.Activity{Worker: "system", Kind: "text", IsError: true,
					Summary: "规划模型配置或额度当前不可用（在跑 Worker 与结果接收不受影响，修改/恢复模型后立即自动续跑）: " + preview(err.Error(), 180)})
			} else {
				e.pauseForInput(t, "规划无法继续，请检查任务数据或执行环境: "+err.Error())
			}
		case ectx.Err() != nil:
			failures, emptyRounds = 0, 0
			return
		case met:
			e.SetPlannerHealth(t.ID, PlannerHealthReady, "", time.Time{}, 0)
			log.Printf("[planner] task %s 判定目标达成: %s", t.ID, reason)
			ownsSettlement := e.markSettling(t.ID)
			if ownsSettlement {
				defer func() {
					if !isTerminalStatus(t.lifecycleSnapshot().Status) {
						e.settling.Delete(t.ID)
					}
				}()
			}
			e.settleGoalWorkers(ectx, t)
			if ectx.Err() != nil {
				return
			}
			if stillMet, err := t.Store.AllGoalsMet(); err != nil || !stillMet {
				nextRound, nextTimerSrc = 5*time.Second, "retry"
				return
			}
			// 所有目标达成 → 持久化任务状态为 done（前端 DTO 会优先展示该终态）。
			if won, err := e.m.SetTaskStatusGuarded(t.ID, "done"); err != nil {
				log.Printf("[planner] task %s 标记完成落库失败: %v", t.ID, err)
				return
			} else if !won {
				return
			}
			// The bounded delivery window has closed; cancel any remaining work.
			e.resources.forgetWaitingTask(t.ID)
			e.cancelExec(t.ID, agent.AbortGoalMet)
		default:
			e.SetPlannerHealth(t.ID, PlannerHealthReady, "", time.Time{}, 0)
			log.Printf("[planner] task %s 规划完成", t.ID)
			failures = 0
			after, progressErr := t.Store.GraphProgress()
			active, activeErr := t.Store.HasPendingIntent()
			if progressErr != nil || activeErr != nil {
				nextRound, nextTimerSrc = 5*time.Second, "retry"
				return
			}
			lastGraphState = after
			if before == after && !active && ectx.Err() == nil {
				emptyRounds++
				if emptyRounds >= 3 {
					e.pauseForInput(t, "连续规划没有产生新的进展，请补充目标、证据或执行指令")
				} else {
					nextRound, nextTimerSrc = 3*time.Second, "empty_retry"
				}
			} else {
				emptyRounds = 0
			}
		}
		e.touch(t.ID)
	}

	for {
		select {
		case <-ctx.Done():
			return
		case <-t.notify:
			runRound("edge") // worker 结束 / finding / kill / resume / seed 首轮
		case <-heartbeat.C:
			// 周期兜底:死锁兜底 + 唤醒去监督飞行中的 worker(steer/kill) + 周期复查。
			runRound(timerSrc)
		}
		// 每次唤醒(边沿或心跳)后重臂心跳:任意规划触发都重算这段静置计时。
		timerSrc = nextTimerSrc
		resetPlannerTimer(heartbeat, nextRound)
	}
}

func (e *Engine) workerLoop(ctx context.Context, t *Task, name string) {
	defer e.resources.forgetWaitingTask(t.ID)
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}
		_, worker := e.snapshotFor(t)
		if worker == nil {
			if sleepCtx(ctx, 1500*time.Millisecond) {
				return
			}
			continue
		}
		if e.IsPaused(t.ID) {
			if sleepCtx(ctx, 1000*time.Millisecond) {
				return
			}
			continue // user-paused: don't claim/execute intents
		}
		if e.IsDeleting(t.ID) {
			return
		}
		if e.isSettling(t.ID) {
			if sleepCtx(ctx, 1000*time.Millisecond) {
				return
			}
			continue // 任务超时收尾中:不再领新意图(在跑的自行收尾,协调器等其 drain)
		}
		if isTerminalStatus(e.m.TaskStatus(t.ID)) {
			if sleepCtx(ctx, 1000*time.Millisecond) {
				return
			}
			continue // 任务已终态(done/failed/timeout):停止领取遗留意图,别在完成后空跑 frontier
		}
		if !e.beginTaskOperation(t.ID) {
			return
		}
		claimed := e.runWorkerStep(ctx, t, name, worker)
		e.decInflight(t.ID)
		if !claimed && sleepCtx(ctx, 800*time.Millisecond) {
			return
		}
	}
}

// runWorkerStep claims one intent from the frontier and fully settles it via
// runIntent. Returns false when nothing was claimable. The pool worker loop is its
// only caller.
func (e *Engine) runWorkerStep(ctx context.Context, t *Task, name string, worker *agent.Worker) bool {
	intent := e.claimNextContext(ctx, t, name)
	if intent == nil {
		return false
	}
	log.Printf("[worker %s] task %s 领取意图 #%d", name, t.ID, intent.ID)
	return e.runIntent(ctx, t, name, worker, intent, "", "")
}

// runIntent executes and fully settles one already-claimed (state=running) intent.
// Both the pool worker loop (via runWorkerStep) and the human-message handler (via
// runDetachedIntent, a dedicated goroutine outside the worker pool) call it, so the
// execute/retry/state-write logic lives in exactly one place. A non-empty message
// is injected as this turn's input through ExecuteWithMessage; requestID keys the
// transcript marker that dedups re-injection across model_error retries. The caller
// must already hold one task-operation admission for the whole sequence so a delete
// cannot observe quiescence between the LLM return and the final DB writes.
func (e *Engine) runIntent(ctx context.Context, t *Task, name string, worker *agent.Worker, intent *db.Node, requestID, message string) bool {
	return e.runIntentWithMode(ctx, t, name, worker, intent, requestID, message, false)
}

func (e *Engine) runIntentWithMode(ctx context.Context, t *Task, name string, worker *agent.Worker, intent *db.Node, requestID, message string, adHoc bool) bool {
	defer e.releaseIntentResources(t, intent)
	hasChatMessage := message != ""
	if !adHoc {
		e.stampFirstRun(t) // 首次真正执行 → 盖 first_run_at + 算 deadline(仅带 timeout 的任务)
	}
	e.touch(t.ID)
	emit := func(r db.Activity) { e.emitActivity(t, r) }
	var baseExec context.Context
	if adHoc {
		baseExec = e.adHocContextFor(ctx, t.ID)
	} else {
		baseExec = e.execContextFor(ctx, t.ID)
	}
	ectx := e.phaseContext(baseExec, t.ID)
	if !adHoc {
		ectx = e.clockCtx(ectx, t, false)
		ectx = agent.WithLiveBudget(ectx, func() agent.LiveBudgetConfig {
			eff := e.resolveTaskBudgetConfig(t)
			return agent.LiveBudgetConfig{
				MaxTurns:       eff.WorkerMaxTurns,
				RunTimeout:     time.Duration(eff.WorkerRunSeconds) * time.Second,
				MaxFreshTokens: eff.WorkerTokenBudget,
				TaskClock:      agent.TaskClock{DeadlineUnix: e.taskDeadline(t)},
			}
		})
	}
	if !adHoc {
		var releaseBudget func()
		ectx, releaseBudget = e.observeRunBudget(ectx, t.ID)
		defer releaseBudget()
	}
	ectx = agent.WithTaskObjective(ectx, t.lifecycleSnapshot().Goal) // cancellable by Pause (or Delete for adHoc); 带任务 deadline
	if ectx.Err() != nil || e.IsDeleting(t.ID) {
		rollbackState := "open"
		if !adHoc && hasChatMessage && e.IsPaused(t.ID) {
			rollbackState = "paused"
		}
		if adHoc {
			rollbackState = "stopped"
		}
		if err := transitionIntentState(t.Store, intent.ID, "running", rollbackState); err != nil {
			log.Printf("[worker %s] task %s 意图 #%d 领取后回退失败: %v", name, t.ID, intent.ID, err)
		}
		return true
	}
	// per-work child context so the planner's kill_work can stop just this work.
	workCtx, workCancel := context.WithCancelCause(ectx)
	e.registerWork(intent.ID, workCancel)
	if _, ok := e.awaitLane(workCtx, t.ID, intent); !ok {
		action, complete := e.detachWork(intent.ID)
		state := "open"
		if action == "pause" || action == "cancel" || errors.Is(context.Cause(workCtx), agent.AbortWorkPausedByUser) || errors.Is(context.Cause(workCtx), agent.AbortWorkCancelledByUser) {
			state = "paused"
		}
		err := settleIntent(e.phaseContext(ctx, t.ID), t.Store, intent.ID, state, "")
		complete(err)
		return true
	}
	// Acquire shared channel concurrency slot if applicable and inject budget env (F21).
	var channelPoolKey string
	var channelReleaseMu sync.Mutex
	var channelRelease func()
	releaseChannelSlot := func() {
		channelReleaseMu.Lock()
		fn := channelRelease
		channelRelease = nil
		channelReleaseMu.Unlock()
		if fn != nil {
			fn()
		}
	}
	acquireChannelSlot := func() {
		if e.channelPool == nil || channelPoolKey == "" {
			return
		}
		capTotal, activeCount, workerBudget, releasePool := e.channelPool.acquire(channelPoolKey, intent.ID, e.m.Workers())
		channelReleaseMu.Lock()
		if channelRelease != nil {
			channelReleaseMu.Unlock()
			releasePool()
			return
		}
		channelRelease = releasePool
		channelReleaseMu.Unlock()
		workCtx = agent.WithExtraBashEnv(workCtx, channelBudgetEnv(capTotal, activeCount, workerBudget))
	}
	if e.channelPool != nil {
		proxyAddr := ""
		if e.m != nil {
			proxyAddr = e.m.GlobalProxy()
		}
		if poolKey := e.channelPool.poolKeyFor(t.ID, proxyAddr, intent); poolKey != "" {
			channelPoolKey = poolKey
			acquireChannelSlot()
			defer releaseChannelSlot()
		}
	}
	// wrap the guard hooks so steer_work can inject a mid-run course-correction
	// for THIS intent (drained before the worker's next tool call).
	iid := intent.ID
	taskEmit := func(a db.Activity) {
		nid := iid
		a.NodeID, a.Worker = &nid, name
		emit(a)
	}
	label := fmt.Sprintf("%s · #%d", name, iid)
	workCtx = intercept.WithTaskContext(workCtx, t.ID, label, taskEmit)
	workCtx = intercept.WithIntent(workCtx, iid)
	// Per-worker approval pause isolation: if THIS worker triggers a high-risk
	// approval, suspend ONLY this worker and release its shared channel slot so
	// sibling workers and the planner keep running without throttling.
	workCtx = intercept.WithApprovalPauseHooks(workCtx,
		func(notice intercept.PendingNotice) {
			if notice.IntentID == 0 {
				notice.IntentID = iid
			}
			e.markWorkerApprovalPaused(notice)
			releaseChannelSlot()
			taskEmit(db.Activity{
				Kind:    "status",
				Summary: fmt.Sprintf("Worker %s 因高危操作审批暂停（仅暂停本 Worker，任务与其余 Worker 继续运行），等待审批 #%d", name, notice.PendingID),
				Detail:  notice.Reason,
			})
		},
		func(_ int64) {
			e.clearWorkerApprovalPaused(iid, t.ID)
			if workCtx.Err() == nil && !e.IsPaused(t.ID) {
				acquireChannelSlot()
			}
		},
	)
	workCtx = intercept.WithRecoverySummary(workCtx, e.m.pg.RecoverySummary(workCtx, t.ID, iid))
	// nudges 有意建在 model_error 重跑循环之外:空转续跑的上限是「这条意图」的总量，
	// 重跑一轮不该把额度清零重来。
	intentToolCap := intentMaxToolCalls(intent)
	initProbeCap, _ := e.effectiveProbeToolCap(t, intentToolCap)
	failureGuard := newWorkerFailureGuardWithBudget(workCancel, initProbeCap)
	e.workMu.Lock()
	if run := e.work[intent.ID]; run != nil {
		run.taskID = t.ID
		run.startedAt = time.Now()
		run.guard = failureGuard
	}
	e.workMu.Unlock()
	requestOperator := e.operatorRequester(t, intent.ID)
	workCtx = agent.WithOperatorRequester(workCtx, requestOperator)
	failureGuard.operatorRequest = func(category, host string) {
		_, err := requestOperator(workCtx, automaticOperatorRequest(category, host))
		if err != nil {
			log.Printf("[operator] intent=%d request persistence failed: %v", intent.ID, err)
		}
	}
	failureGuard.hasCredential = func(host string) bool {
		taskID, _ := strconv.ParseInt(t.ID, 10, 64)
		return agent.HasTaskCredential(e.m.dir, taskID, host)
	}
	failureGuard.setMaxProbeToolsResolver(func() (int, string) {
		return e.effectiveProbeToolCap(t, intentToolCap)
	})
	var contract kernel.IntentContract
	_ = json.Unmarshal(intent.Payload, &contract)
	coverageScope := contract.Scope
	if strings.TrimSpace(coverageScope) == "" {
		coverageScope = fmt.Sprintf("intent:%d", intent.ID)
	}
	baselineBatches := []kernel.EvidenceBatch{}
	if prior, err := t.Store.LatestIntentReceipt(workCtx, intent.ID); err == nil && prior != nil {
		baselineBatches = append(baselineBatches, prior.ValidBatches...)
	}
	var linkage struct {
		Continue int64 `json:"continue_intent_id"`
		Handoff  int64 `json:"handoff_from_intent_id"`
	}
	_ = json.Unmarshal(intent.Payload, &linkage)
	sourceID := linkage.Continue
	if sourceID == 0 {
		sourceID = linkage.Handoff
	}
	sourceScopeMatches := false
	if sourceID > 0 {
		if source, err := t.Store.GetNode(sourceID); err == nil && source != nil {
			var upstreamContract kernel.IntentContract
			if json.Unmarshal(source.Payload, &upstreamContract) == nil {
				sourceScopeMatches = sameCoverageScope(contract.Scope, upstreamContract.Scope)
			}
		}
		if sourceScopeMatches {
			if prior, err := t.Store.LatestIntentReceipt(workCtx, sourceID); err == nil && prior != nil {
				baselineBatches = append(baselineBatches, prior.ValidBatches...)
			}
		}
	}
	failureGuard.seedCoverage(coverageScope, baselineBatches)
	workCtx, requestSettlement := harness.WithSettlementRequest(workCtx)
	e.workerSettle.Store(intent.ID, workerSettleEntry{taskID: t.ID, request: requestSettlement})
	defer e.workerSettle.Delete(intent.ID)
	failureGuard.setSettlementRequester(func(kernel.TerminationCode) { requestSettlement(harness.ReasonMaxTurns) })
	workCtx = agent.WithRunEvidence(workCtx, func() []kernel.EvidenceBatch { return failureGuard.evidenceBatches(false) }, func(batches []kernel.EvidenceBatch) {
		accepted := []kernel.EvidenceBatch{}
		for _, batch := range batches {
			if contract.Scope == "" || sameCoverageScope(contract.Scope, batch.Scope) || (batch.Scope == "" && sourceScopeMatches) {
				accepted = append(accepted, batch)
			}
		}
		failureGuard.addInputCoverage(accepted)
	})
	inputVersions, _ := t.Store.IntentInputEvidenceVersions(workCtx, intent.ID)
	hooks := steerHooks{
		after: func() {
			e.workMu.Lock()
			if run := e.work[iid]; run != nil && run.waitingOperator && run.action == "" {
				run.action = "waiting_operator"
				run.cancel(agent.AbortWorkPausedByUser)
			}
			e.workMu.Unlock()
		},
		inner:    t.Guard.Hooks(),
		failures: failureGuard,
		drain:    func() (string, bool) { return e.drainSteer(iid) },
		close:    func() (string, bool) { return e.drainWorkSteer(iid, true) },
		nudges:   &atomic.Int64{},
		limit:    e.emptyTurnNudgeLimit(),
		label:    label,
	}
	wTaskID, _ := strconv.ParseInt(t.ID, 10, 64)
	var reason harness.TerminalReason
	var wrote agent.WriteCounts
	var err error
	totalWrites := agent.WriteCounts{}
	totalWrites.ConsumedEvidenceVersions = map[int64]int{}
	execute := func() {
		runCtx, configErr := e.operatorContext(workCtx, t)
		if configErr != nil {
			err = configErr
			return
		}
		if hasChatMessage {
			reason, wrote, err = worker.ExecuteWithMessage(runCtx, name, wTaskID, e.m.assets, t.Store, intent, hooks, emit, e.m.enrich, t.NotifyFinding, requestID, message)
		} else {
			reason, wrote, err = worker.Execute(runCtx, name, wTaskID, e.m.assets, t.Store, intent, hooks, emit, e.m.enrich, t.NotifyFinding)
		}
		totalWrites.Facts += wrote.Facts
		totalWrites.Assets += wrote.Assets
		totalWrites.Findings += wrote.Findings
		totalWrites.ResearchGain.Evidence += wrote.ResearchGain.Evidence
		totalWrites.ResearchGain.Artifacts = max(totalWrites.ResearchGain.Artifacts, wrote.ResearchGain.Artifacts)
		totalWrites.EvidenceIDs = append(totalWrites.EvidenceIDs, wrote.EvidenceIDs...)
		for id, version := range wrote.ConsumedEvidenceVersions {
			totalWrites.ConsumedEvidenceVersions[id] = version
		}
		if wrote.DeliveryStatus != "" {
			totalWrites.DeliveryStatus = wrote.DeliveryStatus
		}
		totalWrites.DeliveryFinalized = totalWrites.DeliveryFinalized || wrote.DeliveryFinalized
		if wrote.Checkpoint != nil {
			totalWrites.Checkpoint = wrote.Checkpoint
		}
		if len(wrote.ValidBatches) > 0 {
			totalWrites.ValidBatches = append(totalWrites.ValidBatches, wrote.ValidBatches...)
		}
		if wrote.FinalText != "" {
			totalWrites.FinalText = wrote.FinalText
		}
		if wrote.AbortCode != "" {
			totalWrites.AbortCode = wrote.AbortCode
		}
		totalWrites.Turns += wrote.Turns
		totalWrites.FreshTokens += wrote.FreshTokens
	}
	execute()
	// model_error 收场 → 额外重跑几次（退避后再试）。仅在意图仍属本 work、任务
	// 未暂停/未终止/未取消【且未进入收尾】时重试；本地预算耗尽绝不重试 (F01)。
	maxRetries, retryBackoff := e.modelErrorRetryPolicy()
	automatic := e.automaticRetryPolicy(workCtx, t.ID)
	if automatic != nil {
		maxRetries, retryBackoff = automatic.Attempts, time.Duration(automatic.IntervalMS)*time.Millisecond
	}
	canRetry := func(attempt int) bool {
		automatic = e.automaticRetryPolicy(workCtx, t.ID)
		if automatic != nil {
			maxRetries, retryBackoff = automatic.Attempts, time.Duration(automatic.IntervalMS)*time.Millisecond
			return automatic.Enabled && (maxRetries == 0 || attempt <= maxRetries) &&
				reason == harness.ReasonModelError && !isNoWorkerReplayError(err) && !automaticRetryFinished(err)
		}
		return attempt <= maxRetries && retryableWorkerModelError(reason, err)
	}
	var lastWorkerRetryNotice time.Time
	workerRetryAttempts := 0
	for attempt := 1; canRetry(attempt) &&
		!errors.Is(err, agent.ErrLocalRunBudgetExceeded) &&
		!totalWrites.DeliveryFinalized &&
		workCtx.Err() == nil && ectx.Err() == nil && (adHoc || !e.IsPaused(t.ID)) && !e.isSettling(t.ID); attempt++ {
		log.Printf("[worker %s] task %s 意图 #%d model_error 收场，%v 后重试 (%d/%d)",
			name, t.ID, intent.ID, retryBackoff, attempt, maxRetries)
		if automatic != nil && automatic.Notify && (lastWorkerRetryNotice.IsZero() || time.Since(lastWorkerRetryNotice) >= time.Duration(automatic.NotifyIntervalMS)*time.Millisecond) {
			e.emitModelRetryNotice(t.ID, "worker", "retrying", attempt, retryBackoff)
			lastWorkerRetryNotice = time.Now()
		}
		if sleepCtx(workCtx, retryBackoff) {
			break // 退避期间被取消（终止/暂停）→ 交给下方分支处理
		}
		workerRetryAttempts++
		execute()
		if automatic != nil && automatic.Notify && err == nil {
			e.emitModelRetryNotice(t.ID, "worker", "recovered", attempt, 0)
		}
	}
	if automatic != nil && automatic.Notify && err != nil && reason == harness.ReasonModelError &&
		!automaticRetryFinished(err) && workCtx.Err() == nil && ectx.Err() == nil && !e.IsPaused(t.ID) && !e.isSettling(t.ID) {
		e.emitModelRetryNotice(t.ID, "worker", "exhausted", workerRetryAttempts+1, 0)
	}
	// Capture workCause BEFORE detachWork cancels workCtx.
	wrote = totalWrites
	if code := failureGuard.requestedTerminationCode(); code != "" {
		wrote.AbortCode = code
	}
	workCause := context.Cause(workCtx)
	noProgress := errors.Is(workCause, agent.AbortRepeatedToolFailure) || errors.Is(workCause, agent.AbortNoProgressStagnation)
	// Explicit allow-list for planner kill so local hard timeout can NEVER be misclassified as stopped (F01).
	killed := errors.Is(workCause, agent.AbortKilledByPlanner)
	localBudgetHit := wrote.AbortCode.IsBudgetTerm() ||
		errors.Is(err, agent.ErrLocalRunBudgetExceeded) ||
		isTaskTokenBudgetError(err) ||
		errors.Is(workCause, agent.AbortRunHardTimeout) ||
		reason == harness.ReasonTimeout ||
		reason == harness.ReasonMaxTurns ||
		reason == harness.ReasonTokenBudget
	action, completeWork := e.detachWork(intent.ID)
	if action == "" {
		switch {
		case errors.Is(workCause, agent.AbortWorkPausedByUser):
			action = "pause"
		case errors.Is(workCause, agent.AbortWorkCancelledByUser):
			action = "cancel"
		}
	}
	state, blockedReason := "done", ""
	termCode := kernel.TermCompleted
	switch {
	case action == "waiting_operator":
		state, blockedReason = "paused", db.IntentBlockedOperator
		termCode = kernel.TermPausedByUser
	case action == "pause" || action == "cancel":
		state = "paused"
		if action == "cancel" {
			termCode = kernel.TermCancelledByUser
		} else {
			termCode = kernel.TermPausedByUser
		}
	case ectx.Err() != nil && taskExecutionPaused(context.Cause(ectx)):
		state = "open"
		termCode = kernel.TermPausedByUser
		if errors.Is(context.Cause(ectx), agent.AbortShutdown) {
			termCode = kernel.TermShutdown
		}
	case ectx.Err() != nil && e.isSettling(t.ID):
		state = "exhausted"
		termCode = kernel.TermBudgetTask
	case killed || (ectx.Err() != nil && !adHoc && isTerminalStatus(e.m.TaskStatus(t.ID))):
		state = "stopped"
		if killed {
			termCode = kernel.TermKilledByPlanner
		} else {
			termCode = kernel.TermGoalMet
		}
	case noProgress || localBudgetHit:
		state = "exhausted"
		switch {
		case errors.Is(workCause, agent.AbortNoProgressStagnation):
			termCode = kernel.TermNoProgress
		case errors.Is(workCause, agent.AbortRepeatedToolFailure):
			termCode = kernel.TermRepeatedToolFailure
		case wrote.AbortCode != "":
			termCode = wrote.AbortCode
		case isTaskTokenBudgetError(err):
			termCode = kernel.TermBudgetTask
		default:
			termCode = kernel.TermBudgetRun
		}
	case err != nil:
		state = "blocked"
		termCode = kernel.TermModelError
		if isTaskLLMChainExhausted(err) {
			blockedReason = db.IntentBlockedLLMQuota
		}
	}
	// Distinguish genuine delivery completion from explicit partial/incomplete handback (F25).
	delivery := wrote.DeliveryStatus
	if state == "exhausted" && wrote.DeliveryFinalized && delivery == kernel.DeliveryComplete && (termCode.IsBudgetTerm() || termCode == kernel.TermNoProgress || termCode == kernel.TermRepeatedToolFailure) {
		state = "done"
	}
	if state == "done" {
		switch delivery {
		case kernel.DeliveryPartialCheckpoint, kernel.DeliveryHandedBack:
			state = "exhausted"
		case kernel.DeliveryPreconditionBlocked:
			state = "blocked"
		case "":
			delivery = kernel.DeliveryHandedBack
			state = "exhausted"
		}
	} else if delivery == "" {
		if state == "exhausted" && (wrote.Total() > 0 || wrote.Checkpoint != nil) {
			delivery = kernel.DeliveryPartialCheckpoint
		} else {
			delivery = kernel.DeliveryHandedBack
		}
	}
	for {
		checkErr := e.m.pg.FinishIntentExecutionAudit(t.ID, intent.ID)
		unknown := false
		policy, policyErr := e.m.pg.ExecutionPolicy(context.WithoutCancel(ctx), t.ID)
		if checkErr == nil {
			checkErr = policyErr
		}
		if checkErr == nil {
			if policy.Mode == "auto" {
				checkErr = e.m.pg.QueueExecutionRecoveries(context.WithoutCancel(ctx), t.ID)
				if checkErr == nil {
					unknown, checkErr = e.m.pg.HasUnknownIntentExecution(context.WithoutCancel(ctx), t.ID, intent.ID)
				}
			} else {
				unknown, checkErr = e.m.hasUnknownTaskExecution(t.ID)
			}
		}
		if checkErr != nil {
			log.Printf("[settlement] task %s intent %d 等待执行结果核验: %v", t.ID, intent.ID, checkErr)
			if sleepCtx(ctx, time.Second) {
				completeWork(checkErr)
				return true
			}
			continue
		}
		if unknown {
			if policy.Mode == "auto" {
				if action == "" && !killed && state != "stopped" {
					state, blockedReason = "paused", db.IntentBlockedRecovery
				}
			} else {
				state = "paused"
				blockedReason = db.IntentBlockedExecutionUnknown
				e.pauseForInput(t, "工具执行结果尚未确认，请在审批记录中核验后再恢复任务")
			}
		}
		break
	}
	toolCalls, guardBatches := failureGuard.stats()
	mergedBatches := append([]kernel.EvidenceBatch(nil), wrote.ValidBatches...)
	mergedBatches = append(mergedBatches, guardBatches...)
	tracker := kernel.NewCoverageTracker(coverageScope)
	baselineBatches = failureGuard.evidenceBatches(true)
	tracker.Seed(baselineBatches)
	gain := wrote.ResearchGain
	acceptedBatches := append([]kernel.EvidenceBatch(nil), baselineBatches...)
	for _, batch := range mergedBatches {
		if delta := tracker.Add(batch); delta > 0 {
			gain.Coverage += delta
			acceptedBatches = append(acceptedBatches, batch)
		}
	}
	if inputVersions == nil {
		inputVersions = map[int64]int{}
	}
	for id, version := range wrote.ConsumedEvidenceVersions {
		inputVersions[id] = version
	}
	gain.Assets = wrote.Assets
	var budgetDim, budgetSrc string
	var budgetLim, budgetUsed int64
	if termCode.IsBudgetTerm() {
		eff := e.ResolveTaskBudget(t)
		hitToolLim, hitToolUsed, hitToolSrc := failureGuard.budgetHitInfo()
		switch {
		case hitToolLim > 0:
			budgetDim, budgetLim, budgetUsed, budgetSrc = "tool_calls", int64(hitToolLim), int64(hitToolUsed), hitToolSrc
		case isTaskTokenBudgetError(err) || (reason == harness.ReasonTokenBudget && eff.TaskTokenBudget > 0 && eff.TaskFreshUsed >= eff.TaskTokenBudget):
			termCode = kernel.TermBudgetTask
			budgetDim, budgetLim, budgetUsed, budgetSrc = "tokens", eff.TaskTokenBudget, eff.TaskFreshUsed, eff.TaskTokenSrc
		case reason == harness.ReasonTokenBudget:
			budgetDim, budgetLim, budgetUsed, budgetSrc = "tokens", eff.WorkerTokenBudget, wrote.FreshTokens, eff.WorkerTokenSrc
		case termCode == kernel.TermBudgetTask:
			budgetDim, budgetLim, budgetUsed, budgetSrc = "task_time", int64(eff.TimeoutSeconds), int64(eff.TimeoutSeconds), eff.TimeoutSecSrc
		case reason == harness.ReasonTimeout || errors.Is(workCause, agent.AbortRunHardTimeout):
			budgetDim, budgetLim, budgetUsed, budgetSrc = "run_time", int64(eff.WorkerRunSeconds), int64(eff.WorkerRunSeconds), eff.WorkerRunSecSrc
		case reason == harness.ReasonMaxTurns:
			budgetDim, budgetLim, budgetUsed, budgetSrc = "turns", int64(eff.WorkerMaxTurns), int64(wrote.Turns), eff.WorkerMaxTurnsSrc
		}
	}
	var coverageContract kernel.IntentContract
	_ = json.Unmarshal(intent.Payload, &coverageContract)
	receipt := kernel.RunReceipt{
		CoverageCheckIDs:      coverageContract.CoverageCheckIDs,
		CoverageResults:       wrote.CoverageResults,
		TaskID:                wTaskID,
		ExplorationID:         t.Store.ID(),
		IntentID:              intent.ID,
		TerminationCode:       termCode,
		DeliveryStatus:        delivery,
		SettledState:          state,
		ToolCalls:             toolCalls,
		FactsWritten:          wrote.Facts,
		AssetsWritten:         wrote.Assets,
		FindingsWritten:       wrote.Findings,
		BudgetDimension:       budgetDim,
		BudgetLimit:           budgetLim,
		BudgetUsed:            budgetUsed,
		BudgetSource:          budgetSrc,
		HasCheckpoint:         wrote.Checkpoint != nil,
		ValidBatches:          acceptedBatches,
		Checkpoint:            wrote.Checkpoint,
		Summary:               preview(wrote.FinalText, 240),
		ResearchGain:          &gain,
		InputEvidenceVersions: inputVersions,
	}
	settleErr := settleIntent(e.phaseContext(ctx, t.ID), t.Store, intent.ID, state, blockedReason, receipt)
	completeWork(settleErr)
	if settleErr != nil {
		log.Printf("[worker %s] task %s 意图 #%d 状态 %s 未提交: %v", name, t.ID, intent.ID, state, settleErr)
		return true
	}
	log.Printf("[worker %s] task %s 意图 #%d 结束: %s (写回 %s)", name, t.ID, intent.ID, state, wrote)
	e.touch(t.ID)
	skipNotify := adHoc && (e.IsPaused(t.ID) || isTerminalStatus(e.m.TaskStatus(t.ID)))
	if !skipNotify && state != "open" && state != "paused" {
		t.NotifyDone(intent.ID)
	}

	return true
}

// RunAdHocIntent executes ONE MainAgent-created intent on a paused or terminal
// task in its own goroutine without reviving the task or touching its old queue (F23/F24).
func (e *Engine) RunAdHocIntent(ctx context.Context, t *Task, intentID int64) error {
	if t == nil || intentID <= 0 {
		return fmt.Errorf("invalid ad-hoc intent target")
	}
	if !e.beginTaskOperation(t.ID, true) {
		return fmt.Errorf("task is being deleted")
	}
	release := true
	defer func() {
		if release {
			e.decAdHocInflight(t.ID)
		}
	}()
	_, worker := e.snapshotFor(t)
	if worker == nil {
		return fmt.Errorf("worker 尚未就绪")
	}
	node, err := t.Store.GetNode(intentID)
	if err != nil {
		return err
	}
	if node == nil || node.Kind != db.KindIntent || node.State != "open" || node.Owner != "adhoc" {
		return fmt.Errorf("intent not found")
	}
	release = false
	go func() {
		defer e.decAdHocInflight(t.ID)
		base := e.adHocContextFor(ctx, t.ID)
		admitted, err := e.awaitIntentAdmission(base, t, node, "open", "adhoc", true)
		if err != nil {
			_, _ = t.Store.CompareAndSetIntentState(node.ID, "open", "paused")
			log.Printf("[adhoc] task %s 意图 #%d 未启动: %v", t.ID, node.ID, err)
			return
		}
		e.runIntentWithMode(ctx, t, "adhoc", worker, admitted, "", "", true)
	}()
	return nil
}

// runDetachedIntent reserves one paused intent as open/adhoc, waits for its
// resources, then runs it outside the worker pool. The database CAS excludes
// ordinary pool claims. The goroutine owns a task-operation admission until the
// final receipt commits and uses the server root context for pause/delete/shutdown.
func (e *Engine) runDetachedIntent(ctx context.Context, t *Task, intentID int64, requestID, message, agentMessage string) error {
	if unknown, err := e.m.executionBlocksIntent(ctx, t.ID, intentID); err != nil {
		return err
	} else if unknown {
		return fmt.Errorf("请先在审批记录中核验未确认的工具执行结果")
	}
	if !e.beginTaskOperation(t.ID) {
		return fmt.Errorf("task is being deleted")
	}
	release := true
	defer func() {
		if release {
			e.decInflight(t.ID)
		}
	}()
	_, worker := e.snapshotFor(t)
	if worker == nil {
		return fmt.Errorf("worker 尚未就绪")
	}
	node, err := t.Store.GetNode(intentID)
	if err != nil {
		return err
	}
	if node == nil || node.Kind != db.KindIntent {
		return fmt.Errorf("intent not found")
	}
	changed, err := t.Store.QueueIntentSnapshot(ctx, node)
	if err != nil {
		return err
	}
	if !changed {
		return fmt.Errorf("%w: 意图不再是 paused 状态", db.ErrIntentStateConflict)
	}
	node.State, node.Owner = "open", "adhoc"
	// Record the human turn as a visible activity BEFORE the run starts, so it is
	// ordered ahead of any worker step and never appears without the run happening.
	// Keep the UI copy concise; ExecuteWithMessage writes the server-resolved
	// reference snapshot into the intent transcript as the LLM input.
	uid := intentID
	e.emitActivity(t, db.Activity{NodeID: &uid, Worker: "user", Kind: "user", Summary: message, Detail: message})
	release = false // ownership of the admission passes to the goroutine
	go func() {
		defer e.decInflight(t.ID)
		base := e.execContextFor(ctx, t.ID)
		admitted, err := e.awaitIntentAdmission(base, t, node, "open", "adhoc", false)
		if err != nil {
			_, _ = t.Store.CompareAndSetIntentState(node.ID, "open", "paused")
			log.Printf("[chat] task %s 意图 #%d 未启动: %v", t.ID, node.ID, err)
			return
		}
		e.runIntent(ctx, t, "chat", worker, admitted, requestID, agentMessage)
	}()
	return nil
}

func taskExecutionPaused(cause error) bool {
	var abort *agent.AbortCause
	if !errors.As(cause, &abort) {
		return false
	}
	switch abort.Code {
	case "paused_by_user", "paused_by_orchestrator", "paused_on_reload", "paused_race_guard",
		"queued_for_admission", "llm_unavailable_queued", "task_deleted", "shutdown":
		return true
	default:
		return false
	}
}

func sleepCtx(ctx context.Context, d time.Duration) (done bool) {
	select {
	case <-ctx.Done():
		return true
	case <-time.After(d):
		return false
	}
}

func (e *Engine) claimNext(t *Task, name string) *db.Node {
	return e.claimNextContext(context.Background(), t, name)
}

func (e *Engine) claimNextContext(ctx context.Context, t *Task, name string) *db.Node {
	e.pruneResourceWaiters(t)
	if deadline := e.taskDeadline(t); deadline > 0 && time.Now().Unix() >= deadline {
		return nil
	}
	busy := []int64{}
	e.laneBusy.Range(func(k, v any) bool {
		key := k.(laneKey)
		if key.taskID == t.ID {
			busy = append(busy, key.root)
		}
		return true
	})
	var blockedInScan []intentResourceRequest
	const pageSize = 32
	priority, after := 0, int64(0)
	for ctx.Err() == nil {
		fr, err := t.Store.FrontierExcludingLanesAfter(pageSize, busy, priority, after)
		if err != nil || len(fr) == 0 {
			return nil
		}
		activeIntentIDs, err := t.Store.ActiveIntentIDs()
		if err != nil {
			return nil
		}
		for _, in := range fr {
			request := resourceRequest(t.ID, in, "open")
			blocked := false
			for _, earlier := range blockedInScan {
				if requestsConflict(request, earlier) {
					blocked = true
					break
				}
			}
			if blocked {
				continue
			}
			claimed, err := e.tryClaimIntent(ctx, t, in, "open", name, activeIntentIDs, false)
			if err == nil && claimed {
				return in
			}
			if errors.Is(err, errIntentResourcesBusy) {
				blockedInScan = append(blockedInScan, request)
			}
		}
		if len(fr) < pageSize {
			return nil
		}
		last := fr[len(fr)-1]
		priority, after = last.Priority, last.ID
	}
	return nil
}
