package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/Alexander4731/Vestrail/agent"
	"github.com/Alexander4731/Vestrail/db"
	"github.com/Alexander4731/Vestrail/intercept"
	"github.com/Alexander4731/Vestrail/notify"
)

type automaticRetryExhausted struct{ cause error }

func (e *automaticRetryExhausted) Error() string { return "模型自动重试次数已用尽" }
func (e *automaticRetryExhausted) Unwrap() error { return e.cause }

func automaticRetryFinished(err error) bool {
	var exhausted *automaticRetryExhausted
	return errors.As(err, &exhausted)
}

func resolveAutomaticRetry(global, task *db.AutomaticRetryPolicy) *db.AutomaticRetryPolicy {
	if task != nil {
		p := task.Clamped()
		return &p
	}
	if global != nil {
		p := global.Clamped()
		return &p
	}
	return nil
}

func (s *Server) automaticRetryPolicy(ctx context.Context, taskID string) *db.AutomaticRetryPolicy {
	if s == nil || s.m == nil || s.m.pg == nil {
		return nil
	}
	id, err := parseTaskID(taskID)
	if err != nil {
		return nil
	}
	task, err := s.m.pg.TaskAutomaticRetryPolicy(ctx, id)
	if err != nil {
		// A failed settings read must not accidentally enable additional work.
		return &db.AutomaticRetryPolicy{}
	}
	return resolveAutomaticRetry(s.retryPolicy().Automatic, task)
}

func (e *Engine) automaticRetryPolicy(ctx context.Context, taskID string) *db.AutomaticRetryPolicy {
	return (&Server{m: e.m}).automaticRetryPolicy(ctx, taskID)
}

func (e *Engine) emitModelRetryNotice(taskID, agentKey, stage string, failures int, delay time.Duration) {
	if e.modelRetryNotice != nil {
		e.modelRetryNotice(taskID, agentKey, stage, failures, delay)
	}
}

// Each attempt gets a fresh child context. A model timeout never cancels the
// parent run, and a caller cancellation never creates another attempt.
// Committed streaming output is returned to the session's existing checkpoint
// recovery instead of replaying a request that could duplicate tool effects.
func runAutomaticModelRetry(ctx context.Context, policy func() *db.AutomaticRetryPolicy,
	call func(context.Context) (committed bool, err error),
	notice func(stage string, failures int, delay time.Duration)) error {
	failures := 0
	var lastNotice time.Time
	for {
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		p := policy()
		attemptCtx := ctx
		cancel := func() {}
		if p != nil && p.Enabled {
			attemptCtx, cancel = context.WithTimeout(ctx, time.Duration(p.RequestTimeoutMS)*time.Millisecond)
		}
		committed, err := call(attemptCtx)
		cancel()
		if err == nil {
			if failures > 0 && p != nil && p.Notify && notice != nil {
				notice("recovered", failures, 0)
			}
			return nil
		}
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		if isTaskTokenBudgetError(err) || errors.Is(err, agent.ErrLocalRunBudgetExceeded) || errors.Is(err, agent.AbortRunHardTimeout) {
			return err
		}
		failures++
		p = policy() // live edits apply before admitting another attempt
		if p == nil || !p.Enabled {
			if p != nil && p.Notify && notice != nil {
				notice("exhausted", failures, 0)
			}
			return err
		}
		if committed {
			return err
		}
		if p.Attempts > 0 && failures > p.Attempts {
			if p.Notify && notice != nil {
				notice("exhausted", failures, 0)
			}
			return &automaticRetryExhausted{cause: err}
		}
		delay := time.Duration(p.IntervalMS) * time.Millisecond
		if p.Notify && notice != nil && (lastNotice.IsZero() || time.Since(lastNotice) >= time.Duration(p.NotifyIntervalMS)*time.Millisecond) {
			notice("retrying", failures, delay)
			lastNotice = time.Now()
		}
		finish := intercept.BeginPhase(ctx, "backoff")
		stopped := sleepCtx(ctx, delay)
		finish()
		if stopped {
			return context.Cause(ctx)
		}
	}
}

func (r *taskLLMRuntime) retryNotice(stage string, failures int, delay time.Duration) {
	if r.s == nil {
		return
	}
	if r.s.m != nil && r.s.m.pg != nil && !r.s.m.pg.GetBool(settingNotifyEnabled, true) {
		return
	}
	labels := map[string]string{"retrying": "模型失败，正在自动重试", "recovered": "模型调用已恢复", "exhausted": "模型调用未恢复，需要检查"}
	body := fmt.Sprintf("任务 #%s · %s · 已失败 %d 次", r.taskID, r.agentKey, failures)
	if delay > 0 {
		body += fmt.Sprintf(" · %s 后重试", delay)
	}
	// Never include model error strings, requests, responses or task titles.
	r.s.browserNotifyHub().Publish(notify.BrowserEvent{
		Kind: "model_retry_" + stage, Title: labels[stage], Body: body,
		TaskID: r.taskID, URL: "/function/tasks/detail?id=" + r.taskID,
		Tag:      "model-retry-" + r.taskID + "-" + r.agentKey,
		Severity: "medium", RequireInteraction: stage == "exhausted",
	})
}

func (s *Server) taskRetryPolicy(w http.ResponseWriter, r *http.Request) {
	pg := s.pg(w)
	if pg == nil {
		return
	}
	id, ok := pathInt(r, "id")
	if !ok || id <= 0 {
		writeErr(w, 400, "bad task id")
		return
	}
	task, err := pg.GetTask(id)
	if err != nil {
		writeErr(w, 500, err.Error())
		return
	}
	if task == nil {
		writeErr(w, 404, "task not found")
		return
	}
	if r.Method == http.MethodPut {
		var req struct {
			Policy json.RawMessage `json:"policy"`
		}
		if err := decodeLimited(w, r, &req, 4096, false); err != nil {
			writeBodyDecodeError(w, err, err.Error())
			return
		}
		if len(req.Policy) == 0 {
			writeErr(w, 400, "policy is required; use null to inherit")
			return
		}
		var policy *db.AutomaticRetryPolicy
		if err := json.Unmarshal(req.Policy, &policy); err != nil {
			writeErr(w, 400, "invalid retry policy")
			return
		}
		if err := pg.SetTaskAutomaticRetryPolicy(id, policy); err != nil {
			writeErr(w, 500, err.Error())
			return
		}
		if s.engine != nil {
			s.engine.NotifyLLMRecovered()
		}
	}
	override, err := pg.TaskAutomaticRetryPolicy(r.Context(), id)
	if err != nil {
		writeErr(w, 500, err.Error())
		return
	}
	writeJSON(w, 200, map[string]any{"policy": override, "effective": resolveAutomaticRetry(pg.LLMRetryPolicy().Automatic, override), "task_id": strconv.FormatInt(id, 10)})
}
