package kernel

import "time"

// TerminationCode names the authoritative reason an agent run stopped.
type TerminationCode string

const (
	TermCompleted           TerminationCode = "completed"
	TermBudgetRun           TerminationCode = "budget_run"            // 角色自身软/硬时长或 MaxTurns 耗尽
	TermBudgetTask          TerminationCode = "budget_task"           // 任务总 deadline 耗尽
	TermNoProgress          TerminationCode = "no_progress"           // 停滞守卫交回
	TermRepeatedToolFailure TerminationCode = "repeated_tool_failure" // 同一工具连续失败交回
	TermKilledByPlanner     TerminationCode = "killed_by_planner"     // Planner 主动 kill_work
	TermPausedByUser        TerminationCode = "paused_by_user"        // 人工暂停任务/工作
	TermCancelledByUser     TerminationCode = "cancelled_by_user"     // 人工删除任务/工作
	TermGoalMet             TerminationCode = "goal_met"              // 目标已达成终止剩余工作
	TermModelError          TerminationCode = "model_error"           // 真正的模型/网络传输失败
	TermShutdown            TerminationCode = "shutdown"              // 进程关闭
)

const (
	DefaultHardBuffer  = 15 * time.Second
	MinSettleReserve   = 20 * time.Second
	MaxSettleReserve   = 90 * time.Second
	MinShortRunReserve = 5 * time.Second
	ShortRunThreshold  = 30 * time.Second
)

// BudgetPlan splits a run's wall-clock budget into an exploration window,
// a bounded settlement window, and a final hard backstop buffer.
type BudgetPlan struct {
	ComputedAt    time.Time     // origin for task-clamped durations
	Total         time.Duration // 0 = unlimited
	Explore       time.Duration // soft explore deadline; 0 = unlimited
	SettleReserve time.Duration // bounded wrap-up window after explore ends
	HardBuffer    time.Duration // final hard-kill cushion after Total
	ClampedByTask bool
	TaskExpired   bool
}

type BudgetPolicy struct {
	SettleSeconds     int  `json:"settle_seconds"`
	HardBufferSeconds *int `json:"hard_buffer_seconds"`
}

// FreshTokens computes actual non-cached ("实际消耗口径") token spend:
//
//	max(0, input - min(input, max(0, cacheRead))) + max(0, output)
//
// Normalized provider InputTokens already includes both cache reads and cache
// creation. Cache creation is therefore counted once without adding it again.
func FreshTokens(input, output, cacheRead, cacheWrite int) int64 {
	in := max(0, input)
	cr := min(in, max(0, cacheRead))
	freshIn := in - cr
	return int64(freshIn) + int64(max(0, output))
}

// TaskBudgetOverrides stores per-task budget overrides persisted in tasks.budget_overrides.
// Pointer semantics:
//   - nil   = inherit from role/global default
//   - 0     = explicitly unlimited (where 0 means unlimited)
//   - > 0   = explicit hard cap
type TaskBudgetOverrides struct {
	MaxWorkers          *int   `json:"max_workers,omitempty"`
	TaskTokenBudget     *int64 `json:"task_token_budget,omitempty"`
	WorkerTokenBudget   *int64 `json:"worker_token_budget,omitempty"`
	WorkerMaxTurns      *int   `json:"worker_max_turns,omitempty"`
	WorkerMaxToolCalls  *int   `json:"worker_max_tool_calls,omitempty"`
	WorkerRunSeconds    *int   `json:"worker_run_seconds,omitempty"`
	PlannerMaxTurns     *int   `json:"planner_max_turns,omitempty"`
	PlannerRunSeconds   *int   `json:"planner_run_seconds,omitempty"`
	GoalsMaxTurns       *int   `json:"goals_max_turns,omitempty"`
	TimeoutSeconds      *int   `json:"timeout_seconds,omitempty"`
	IgnoreIntentToolCap *bool  `json:"ignore_intent_tool_cap,omitempty"`
}

func (o TaskBudgetOverrides) Clone() TaskBudgetOverrides {
	cpInt := func(p *int) *int {
		if p == nil {
			return nil
		}
		v := *p
		return &v
	}
	cpInt64 := func(p *int64) *int64 {
		if p == nil {
			return nil
		}
		v := *p
		return &v
	}
	cpBool := func(p *bool) *bool {
		if p == nil {
			return nil
		}
		v := *p
		return &v
	}
	return TaskBudgetOverrides{
		MaxWorkers:          cpInt(o.MaxWorkers),
		TaskTokenBudget:     cpInt64(o.TaskTokenBudget),
		WorkerTokenBudget:   cpInt64(o.WorkerTokenBudget),
		WorkerMaxTurns:      cpInt(o.WorkerMaxTurns),
		WorkerMaxToolCalls:  cpInt(o.WorkerMaxToolCalls),
		WorkerRunSeconds:    cpInt(o.WorkerRunSeconds),
		PlannerMaxTurns:     cpInt(o.PlannerMaxTurns),
		PlannerRunSeconds:   cpInt(o.PlannerRunSeconds),
		GoalsMaxTurns:       cpInt(o.GoalsMaxTurns),
		TimeoutSeconds:      cpInt(o.TimeoutSeconds),
		IgnoreIntentToolCap: cpBool(o.IgnoreIntentToolCap),
	}
}

// ComputeBudgetPlan derives a unified two-phase budget for Worker, Planner,
// and MainAgent. ownSeconds <= 0 means the agent itself has no time cap
// (never silently rewritten to 5 minutes).
func ComputeBudgetPlan(ownSeconds int, taskDeadlineUnix int64, now time.Time) BudgetPlan {
	return ComputeBudgetPlanWithPolicy(ownSeconds, taskDeadlineUnix, now, BudgetPolicy{})
}

func ComputeBudgetPlanWithPolicy(ownSeconds int, taskDeadlineUnix int64, now time.Time, policy BudgetPolicy) BudgetPlan {
	hard := DefaultHardBuffer
	if policy.HardBufferSeconds != nil {
		hard = time.Duration(max(0, *policy.HardBufferSeconds)) * time.Second
	}
	var own time.Duration
	if ownSeconds > 0 {
		own = time.Duration(ownSeconds) * time.Second
	}
	var total time.Duration
	var clamped bool
	if taskDeadlineUnix > 0 {
		rem := time.Unix(taskDeadlineUnix, 0).Sub(now)
		if rem <= 0 {
			return BudgetPlan{TaskExpired: true, ClampedByTask: true}
		}
		if own <= 0 || rem <= own+hard {
			usable := max(time.Duration(0), rem-hard)
			if usable == 0 {
				return BudgetPlan{TaskExpired: true, ClampedByTask: true, HardBuffer: min(hard, rem)}
			}
			total = usable
			clamped = true
		} else {
			total = own
		}
	} else {
		total = own
	}
	if total <= 0 {
		reserve := MinSettleReserve
		if policy.SettleSeconds > 0 {
			reserve = time.Duration(policy.SettleSeconds) * time.Second
		}
		return BudgetPlan{SettleReserve: reserve, HardBuffer: hard}
	}
	var reserve time.Duration
	if policy.SettleSeconds > 0 {
		reserve = min(time.Duration(policy.SettleSeconds)*time.Second, total/2)
	} else if total <= ShortRunThreshold {
		reserve = total / 3
		if reserve < MinShortRunReserve && total > MinShortRunReserve {
			reserve = MinShortRunReserve
		}
		if reserve >= total {
			reserve = total / 2
		}
	} else {
		reserve = total / 5
		if reserve < MinSettleReserve {
			reserve = MinSettleReserve
		}
		if reserve > MaxSettleReserve {
			reserve = MaxSettleReserve
		}
	}
	return BudgetPlan{
		ComputedAt:    now,
		Total:         total,
		Explore:       total - reserve,
		SettleReserve: reserve,
		HardBuffer:    hard,
		ClampedByTask: clamped,
	}
}

// Deadlines preserves the origin of each duration: role budgets start with the
// run, whereas task-clamped durations are measured from the snapshot's time.
func (p BudgetPlan) Deadlines(runStart time.Time) (explore, settle, hard time.Time) {
	if p.TaskExpired {
		return runStart, runStart, runStart
	}
	if p.Total <= 0 {
		return
	}
	origin := runStart
	if p.ClampedByTask && !p.ComputedAt.IsZero() {
		origin = p.ComputedAt
	}
	return origin.Add(p.Explore), origin.Add(p.Total), origin.Add(p.HardDuration())
}

// HardDuration returns the total duration until the hard backstop fires.
func (p BudgetPlan) HardDuration() time.Duration {
	if p.Total <= 0 {
		return 0
	}
	return p.Total + p.HardBuffer
}

// IsBudgetTerm reports whether code represents a local budget exhaustion rather
// than a transient provider error.
func (c TerminationCode) IsBudgetTerm() bool {
	return c == TermBudgetRun || c == TermBudgetTask
}
