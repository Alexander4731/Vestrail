package server

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Alexander4731/Vestrail/agent"
	"github.com/Alexander4731/Vestrail/kernel"
)

// WorkerPoolStatusDTO reports real-time Worker pool utilization, frontier readiness,
// and wait-reason diagnostics so neither operators nor the Planner wonder why
// fewer than X workers are active.
type WorkerPoolStatusDTO struct {
	Desired           int    `json:"desired_workers"`
	ActiveLoops       int    `json:"active_loops"`
	DrainingLoops     int    `json:"draining_loops"`
	Running           int    `json:"running_workers"`
	ClaimableReady    int    `json:"claimable_ready"`
	WaitingDeps       int    `json:"waiting_deps"`
	WaitingLaneOrLock int    `json:"waiting_lane_or_lock"`
	ApprovalPaused    int    `json:"approval_paused"`
	NeedDispatch      int    `json:"need_dispatch"`
	IdleReason        string `json:"idle_reason,omitempty"`
}

func (s WorkerPoolStatusDTO) ToMap() map[string]any {
	m := map[string]any{
		"desired_workers":      s.Desired,
		"active_loops":         s.ActiveLoops,
		"draining_loops":       s.DrainingLoops,
		"running_workers":      s.Running,
		"claimable_ready":      s.ClaimableReady,
		"waiting_deps":         s.WaitingDeps,
		"waiting_lane_or_lock": s.WaitingLaneOrLock,
		"approval_paused":      s.ApprovalPaused,
		"need_dispatch":        s.NeedDispatch,
	}
	if s.IdleReason != "" {
		m["idle_reason"] = s.IdleReason
	}
	return m
}

const (
	slotActive int32 = iota
	slotDraining
	slotExiting
	slotExited
)

type workerSlot struct {
	seq   int
	name  string
	state atomic.Int32
	wake  chan struct{}
}

func (s *workerSlot) beginDrainExit() bool {
	return s != nil && s.state.CompareAndSwap(slotDraining, slotExiting)
}

func (s *workerSlot) nudge() {
	if s == nil {
		return
	}
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

type taskWorkerPool struct {
	mu      sync.Mutex
	nextSeq int
	slots   []*workerSlot
}

func (p *taskWorkerPool) activeCountLocked() int {
	n := 0
	alive := p.slots[:0]
	for _, s := range p.slots {
		state := s.state.Load()
		if state == slotExited {
			continue
		}
		alive = append(alive, s)
		if state == slotActive {
			n++
		}
	}
	p.slots = alive
	return n
}

func (e *Engine) poolForTask(taskID string) *taskWorkerPool {
	v, _ := e.workerPools.LoadOrStore(taskID, &taskWorkerPool{})
	return v.(*taskWorkerPool)
}

func (e *Engine) ActiveWorkerLoops(taskID string) int {
	if e == nil || taskID == "" {
		return 0
	}
	v, ok := e.workerPools.Load(taskID)
	if !ok {
		return 0
	}
	p := v.(*taskWorkerPool)
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.activeCountLocked()
}

func (e *Engine) DrainingWorkerLoops(taskID string) int {
	value, ok := e.workerPools.Load(taskID)
	if !ok {
		return 0
	}
	pool := value.(*taskWorkerPool)
	pool.mu.Lock()
	defer pool.mu.Unlock()
	count := 0
	for _, slot := range pool.slots {
		if slot.state.Load() == slotDraining {
			count++
		}
	}
	return count
}

// reconcileTaskWorkersLive dynamically scales a running task's worker goroutines
// up (2 -> 10 immediately) or down (10 -> 3 via graceful post-intent drain).
func (e *Engine) reconcileTaskWorkersLive(t *Task) {
	if e == nil || t == nil {
		return
	}
	if _, started := e.started.Load(t.ID); !started {
		return
	}
	e.deleteMu.RLock()
	if e.stopping || e.IsDeleting(t.ID) {
		e.deleteMu.RUnlock()
		return
	}
	e.runtimeMu.Lock()
	rt := e.runtimes[t.ID]
	e.runtimeMu.Unlock()
	if rt == nil || rt.ctx.Err() != nil {
		e.deleteMu.RUnlock()
		return
	}
	desired := max(1, e.resolveTaskBudgetConfig(t).Workers)
	pool := e.poolForTask(t.ID)
	pool.mu.Lock()
	active := pool.activeCountLocked()

	// Revive draining slots first if scaling back up before they exited.
	if active < desired {
		for _, s := range pool.slots {
			if active >= desired {
				break
			}
			if s.state.CompareAndSwap(slotDraining, slotActive) {
				active++
				s.nudge()
			}
		}
	}
	toSpawn := 0
	var spawned []*workerSlot
	if active < desired {
		toSpawn = desired - active
		rt.wg.Add(toSpawn)
		for i := 0; i < toSpawn; i++ {
			pool.nextSeq++
			slot := &workerSlot{
				seq:  pool.nextSeq,
				name: fmt.Sprintf("work#%d", pool.nextSeq),
				wake: make(chan struct{}, 1),
			}
			pool.slots = append(pool.slots, slot)
			spawned = append(spawned, slot)
		}
	} else if active > desired {
		toDrain := active - desired
		// Drain highest-numbered slots first.
		for i := len(pool.slots) - 1; i >= 0 && toDrain > 0; i-- {
			s := pool.slots[i]
			if s.state.CompareAndSwap(slotActive, slotDraining) {
				s.nudge()
				toDrain--
			}
		}
	}
	pool.mu.Unlock()
	e.deleteMu.RUnlock()

	for _, slot := range spawned {
		s := slot
		go func() {
			defer func() {
				s.state.Store(slotExited)
				rt.wg.Done()
			}()
			e.elasticWorkerLoop(rt.ctx, t, s)
		}()
	}
}

func (e *Engine) elasticWorkerLoop(ctx context.Context, t *Task, slot *workerSlot) {
	defer e.resources.forgetWaitingTask(t.ID)
	for {
		if slot.beginDrainExit() {
			return
		}
		select {
		case <-ctx.Done():
			return
		default:
		}
		_, worker := e.snapshotFor(t)
		if worker == nil {
			if sleepOrWake(ctx, slot, 1500*time.Millisecond) {
				return
			}
			continue
		}
		if e.IsPaused(t.ID) {
			if sleepOrWake(ctx, slot, 1000*time.Millisecond) {
				return
			}
			continue
		}
		if e.IsDeleting(t.ID) {
			return
		}
		if e.isSettling(t.ID) {
			if sleepOrWake(ctx, slot, 1000*time.Millisecond) {
				return
			}
			continue
		}
		if isTerminalStatus(e.m.TaskStatus(t.ID)) {
			if sleepOrWake(ctx, slot, 1000*time.Millisecond) {
				return
			}
			continue
		}
		if slot.beginDrainExit() {
			return
		}
		if !e.beginTaskOperation(t.ID) {
			return
		}
		claimed := e.runWorkerStep(ctx, t, slot.name, worker)
		e.decInflight(t.ID)
		if slot.beginDrainExit() {
			return
		}
		if !claimed && sleepOrWake(ctx, slot, 600*time.Millisecond) {
			return
		}
	}
}

func sleepOrWake(ctx context.Context, slot *workerSlot, d time.Duration) bool {
	if slot == nil {
		return sleepCtx(ctx, d)
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return true
	case <-slot.wake:
		return slot.beginDrainExit()
	case <-timer.C:
		return slot.beginDrainExit()
	}
}

// WorkerPoolStatus computes live Worker utilization, claimable frontier supply,
// and explicit wait reasons for task t.
func (e *Engine) WorkerPoolStatus(t *Task) WorkerPoolStatusDTO {
	if e == nil || t == nil {
		return WorkerPoolStatusDTO{Desired: defaultWorkers}
	}
	desired := max(1, e.resolveTaskBudgetConfig(t).Workers)
	activeLoops := e.ActiveWorkerLoops(t.ID)
	approvalPaused := len(e.ApprovalPausedWorkers(t.ID))

	busyLanes := map[int64]bool{}
	e.laneBusy.Range(func(k, _ any) bool {
		lk := k.(laneKey)
		if lk.taskID == t.ID {
			busyLanes[lk.root] = true
		}
		return true
	})

	running := 0
	claimable := 0
	waitingDeps := 0
	waitingLaneLock := 0

	if t.Store != nil {
		if runNodes, err := t.Store.IntentsInState("running"); err == nil {
			running = len(runNodes)
		}
		if openNodes, err := t.Store.IntentsInState("open"); err == nil && len(openNodes) > 0 {
			activeSet, _ := t.Store.ActiveIntentIDs()
			for _, n := range openNodes {
				if n.Owner == "adhoc" {
					continue // reserved for the explicit human continuation
				}
				laneRoot := agent.IntentLaneRoot(n)
				if laneRoot > 0 && busyLanes[laneRoot] {
					waitingLaneLock++
					continue
				}
				if ok, _ := kernel.CanClaimIntent(intentScheduleInfoFromNode(n), nil, activeSet); !ok {
					waitingDeps++
					continue
				}
				if !e.resources.available(resourceRequest(t.ID, n, "open")) {
					waitingLaneLock++
					continue
				}
				claimable++
			}
		}
	} else {
		e.workMu.Lock()
		running = len(e.work)
		e.workMu.Unlock()
	}

	needDispatch := max(0, desired+1-running-claimable)
	var idleReason string
	if running < desired {
		ph := e.PlannerHealth(t.ID)
		lc := t.lifecycleSnapshot()
		switch {
		case isTerminalStatus(lc.Status):
			idleReason = "任务已进入终态"
		case lc.Paused || e.IsPaused(t.ID):
			idleReason = "任务已暂停"
		case ph.State == PlannerHealthNeedsConfig:
			idleReason = "规划器等待可用模型配置恢复"
		case ph.State == PlannerHealthWaitingBudget:
			idleReason = "已达任务 Token 预算上限，等待调高预算"
		case ph.State == PlannerHealthWaitingModel:
			idleReason = "规划器模型瞬时退避重试中"
		case claimable > 0:
			idleReason = fmt.Sprintf("队列中有 %d 条就绪意图正在等待空闲 Worker 认领", claimable)
		case waitingDeps > 0 && waitingLaneLock > 0:
			idleReason = fmt.Sprintf("队列中 %d 条意图等待前置依赖、%d 条意图等待执行线/资源锁", waitingDeps, waitingLaneLock)
		case waitingDeps > 0:
			idleReason = fmt.Sprintf("队列中有 %d 条意图正在等待前置依赖步骤完成", waitingDeps)
		case waitingLaneLock > 0:
			idleReason = fmt.Sprintf("队列中有 %d 条接力/互斥意图正在等待上游执行线或排他锁释放", waitingLaneLock)
		case ph.State == PlannerHealthPlanning:
			idleReason = "规划器正在分析态势生成下一批探索意图"
		default:
			idleReason = "当前无待认领的独立意图，等待在跑探索产出新线索后由规划器派发"
		}
	}

	return WorkerPoolStatusDTO{
		Desired:           desired,
		ActiveLoops:       activeLoops,
		DrainingLoops:     e.DrainingWorkerLoops(t.ID),
		Running:           running,
		ClaimableReady:    claimable,
		WaitingDeps:       waitingDeps,
		WaitingLaneOrLock: waitingLaneLock,
		ApprovalPaused:    approvalPaused,
		NeedDispatch:      needDispatch,
		IdleReason:        idleReason,
	}
}
