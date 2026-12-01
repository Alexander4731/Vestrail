package agent

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"time"

	"github.com/Alexander4731/Vestrail/intercept"
	"github.com/Alexander4731/Vestrail/kernel"
	"github.com/Autumn-27/norma/agentcore"
	"github.com/Autumn-27/norma/harness"
	actool "github.com/Autumn-27/norma/tool"
)

// ErrLocalRunBudgetExceeded signals that a run stopped because its own local
// wall-clock budget (or task deadline clamp) expired — never a transient model outage.
var ErrLocalRunBudgetExceeded = errors.New("单次运行预算已耗尽")

// BudgetTimeoutError wraps a local hard-timeout abort cause with its kernel TerminationCode.
type BudgetTimeoutError struct {
	Code  kernel.TerminationCode
	Cause error
}

func (e *BudgetTimeoutError) Error() string {
	if e.Cause != nil {
		return fmt.Sprintf("%s: %v", ErrLocalRunBudgetExceeded.Error(), e.Cause)
	}
	return ErrLocalRunBudgetExceeded.Error()
}

func (e *BudgetTimeoutError) Unwrap() []error {
	if e.Cause != nil {
		return []error{ErrLocalRunBudgetExceeded, e.Cause}
	}
	return []error{ErrLocalRunBudgetExceeded}
}

type extraBashEnvKey struct{}
type runBudgetObserverKey struct{}
type liveBudgetKey struct{}

// LiveBudgetConfig provides dynamic mid-run budget parameters resolved at every
// controllable boundary so global/task budget updates apply without restarting runs.
type LiveBudgetConfig struct {
	MaxTurns       int
	RunTimeout     time.Duration
	MaxFreshTokens int64
	TaskClock      TaskClock
	Policy         kernel.BudgetPolicy
}

// WithLiveBudget attaches a dynamic budget resolver to ctx.
func WithLiveBudget(ctx context.Context, fn func() LiveBudgetConfig) context.Context {
	if fn == nil {
		return ctx
	}
	return context.WithValue(ctx, liveBudgetKey{}, fn)
}

func liveBudgetFrom(ctx context.Context) func() LiveBudgetConfig {
	if ctx == nil {
		return nil
	}
	fn, _ := ctx.Value(liveBudgetKey{}).(func() LiveBudgetConfig)
	return fn
}

// WithRunBudgetObserver reports the hard deadline computed for an actual run.
func WithRunBudgetObserver(ctx context.Context, observe func(time.Time)) context.Context {
	return context.WithValue(ctx, runBudgetObserverKey{}, observe)
}

// WithExtraBashEnv appends extra KEY=VALUE pairs (e.g. shared channel concurrency budget)
// to a worker's subprocess environment without mutating shared Worker state (F21).
func WithExtraBashEnv(ctx context.Context, env []string) context.Context {
	if len(env) == 0 {
		return ctx
	}
	return context.WithValue(ctx, extraBashEnvKey{}, append(append([]string(nil), extraBashEnvFrom(ctx)...), env...))
}

func extraBashEnvFrom(ctx context.Context) []string {
	if ctx == nil {
		return nil
	}
	v, _ := ctx.Value(extraBashEnvKey{}).([]string)
	return v
}

// resolveBudgetPlan computes the unified Explore/Settle/Hard budget plan for any
// role (Worker, Planner, MainAgent). ownTimeout <= 0 means unlimited (F02/F03).
func resolveBudgetPlan(ownTimeout time.Duration, tc TaskClock) kernel.BudgetPlan {
	return resolveBudgetPlanWithPolicy(ownTimeout, tc, kernel.BudgetPolicy{})
}

func resolveBudgetPlanWithPolicy(ownTimeout time.Duration, tc TaskClock, policy kernel.BudgetPolicy) kernel.BudgetPlan {
	ownSec := int(ownTimeout / time.Second)
	if ownTimeout > 0 && ownSec <= 0 {
		ownSec = 1
	}
	deadline := tc.DeadlineUnix
	if tc.Final {
		deadline = 0
	}
	return kernel.ComputeBudgetPlanWithPolicy(ownSec, deadline, time.Now(), policy)
}

// runBudgetDeadline attaches the exploration approval deadline and final hard backstop
// (Total + HardBuffer) using the unified two-phase BudgetPlan (F01/F03).
func runBudgetDeadline(ctx context.Context, plan kernel.BudgetPlan) (context.Context, context.CancelFunc) {
	if plan.TaskExpired {
		return context.WithDeadlineCause(ctx, time.Now().Add(-time.Second), AbortRunHardTimeout)
	}
	if plan.Total <= 0 {
		return ctx, func() {}
	}
	now := time.Now()
	hardDeadline := now.Add(plan.HardDuration())
	if observe, ok := ctx.Value(runBudgetObserverKey{}).(func(time.Time)); ok {
		observe(hardDeadline)
	}
	ctx = intercept.WithApprovalDeadline(ctx, now.Add(plan.Explore))
	ctx = harness.WithPhaseDeadlines(ctx, now.Add(plan.Explore), now.Add(plan.Total))
	return context.WithDeadlineCause(ctx, hardDeadline, AbortRunHardTimeout)
}

// runDynamicBudgetDeadline installs a resettable hard-timeout backstop driven by
// planFn so raising or clearing wall-clock limits mid-run pushes out or disarms
// AbortRunHardTimeout instead of firing a stale context deadline.
func runDynamicBudgetDeadline(ctx context.Context, planFn func() kernel.BudgetPlan) (context.Context, context.CancelFunc) {
	if planFn == nil {
		return ctx, func() {}
	}
	initial := planFn()
	if initial.TaskExpired {
		return context.WithDeadlineCause(ctx, time.Now().Add(-time.Second), AbortRunHardTimeout)
	}
	startTime := time.Now()
	observe, _ := ctx.Value(runBudgetObserverKey{}).(func(time.Time))
	ctx = intercept.WithLiveApprovalDeadline(ctx, func() time.Time {
		explore, _, _ := planFn().Deadlines(startTime)
		return explore
	})
	if initial.Total > 0 {
		if observe != nil {
			_, _, hard := initial.Deadlines(startTime)
			observe(hard)
		}
	}
	runCtx, cancelCause := context.WithCancelCause(ctx)
	go func() {
		timer := time.NewTimer(250 * time.Millisecond)
		defer timer.Stop()
		for {
			plan := planFn()
			wait := 250 * time.Millisecond
			if plan.TaskExpired {
				cancelCause(AbortRunHardTimeout)
				return
			}
			if plan.Total > 0 {
				_, _, hardDeadline := plan.Deadlines(startTime)
				if observe != nil {
					observe(hardDeadline)
				}
				rem := time.Until(hardDeadline)
				if rem <= 0 {
					cancelCause(AbortRunHardTimeout)
					return
				}
				if rem < wait {
					wait = rem
				}
			}
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(wait)
			select {
			case <-runCtx.Done():
				return
			case <-timer.C:
			}
		}
	}()
	return runCtx, func() {
		cancelCause(nil)
	}
}

// runDeadline is retained for existing internal tests/callers.
func runDeadline(ctx context.Context, duration time.Duration) (context.Context, context.CancelFunc) {
	if duration <= 0 {
		return ctx, func() {}
	}
	plan := kernel.ComputeBudgetPlan(max(1, int(duration/time.Second)), 0, time.Now())
	return runBudgetDeadline(ctx, plan)
}

func resumeSession(s *agentcore.Session, id string) error {
	if err := s.Resume(id); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("恢复会话 %s 失败: %w", id, err)
	}
	return nil
}

var finalPlannerAllowed = map[string]bool{
	"graph_overview": true, "list_goals": true, "list_facts": true, "node_detail": true, "expand_digest": true,
	"list_findings": true, "get_worker_output": true, "get_worker_trace": true,
	"search_all_worker_traces": true, "prove_goal": true, "goal_met": true,
}

type finalPlannerHooks struct{ harness.HookRunner }

func (h finalPlannerHooks) PreToolUse(ctx context.Context, name string, input []byte) (bool, string, []byte) {
	if !finalPlannerAllowed[name] {
		return true, "终局判定仅允许读取证据和确认目标", nil
	}
	if h.HookRunner != nil {
		return h.HookRunner.PreToolUse(ctx, name, input)
	}
	return false, "", nil
}

func finalPlannerTools(tools []actool.CoreTool) []actool.CoreTool {
	out := make([]actool.CoreTool, 0, len(tools))
	for _, tool := range tools {
		if finalPlannerAllowed[tool.Name()] {
			out = append(out, tool)
		}
	}
	return out
}
