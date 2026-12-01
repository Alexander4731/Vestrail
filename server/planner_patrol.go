package server

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/Alexander4731/Vestrail/agent"
)

const plannerPatrolInterval = 20 * time.Second
const plannerPatrolCooldown = 90 * time.Second

type WorkerHealth struct {
	IntentID         int64     `json:"intent_id"`
	StartedAt        time.Time `json:"started_at"`
	LastProgressAt   time.Time `json:"last_progress_at"`
	ToolCalls        int       `json:"tool_calls"`
	ToolBudget       int       `json:"tool_budget"`
	MeaningfulWrites int       `json:"meaningful_writes"`
	EvidenceBatches  int       `json:"evidence_batches"`
	StagnantTurns    int       `json:"stagnant_turns"`
	ConsecutiveErrs  int       `json:"consecutive_errors"`
	LastErrorClass   string    `json:"last_error_class,omitempty"`
}

func (g *workerFailureGuard) HealthSnapshot() WorkerHealth {
	g.mu.Lock()
	budget := g.maxProbeToolsFn
	snapshot := WorkerHealth{ToolCalls: g.probeToolCount, ToolBudget: g.maxProbeTools,
		MeaningfulWrites: g.meaningfulWrites, EvidenceBatches: len(g.validBatches),
		StagnantTurns: g.stagnantTurns, ConsecutiveErrs: g.consecutiveErrs,
		LastErrorClass: g.lastErrorClass, LastProgressAt: g.lastProgressAt}
	g.mu.Unlock()
	if budget != nil {
		snapshot.ToolBudget, _ = budget()
	}
	return snapshot
}

func (e *Engine) workerHealth(taskID string) []WorkerHealth {
	type handle struct {
		id    int64
		start time.Time
		guard *workerFailureGuard
	}
	var handles []handle
	e.workMu.Lock()
	for id, run := range e.work {
		if run.taskID == taskID && !run.settling && !run.closing && run.action == "" && run.guard != nil {
			handles = append(handles, handle{id, run.startedAt, run.guard})
		}
	}
	e.workMu.Unlock()
	out := make([]WorkerHealth, 0, len(handles))
	for _, handle := range handles {
		snap := handle.guard.HealthSnapshot()
		snap.IntentID, snap.StartedAt = handle.id, handle.start
		if snap.LastProgressAt.IsZero() {
			snap.LastProgressAt = handle.start
		}
		out = append(out, snap)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].IntentID < out[j].IntentID })
	return out
}

func (h WorkerHealth) abnormal(now time.Time) bool {
	return h.StagnantTurns >= 2 || h.ConsecutiveErrs >= 3 ||
		(h.ToolBudget > 0 && h.ToolCalls*10 >= h.ToolBudget*6 && h.MeaningfulWrites == 0) ||
		(!h.LastProgressAt.IsZero() && now.Sub(h.LastProgressAt) >= 3*time.Minute)
}

func (e *Engine) patrolWorkers(t *Task, now time.Time) int {
	if e.IsPaused(t.ID) || e.IsDeleting(t.ID) || e.isSettling(t.ID) {
		return 0
	}
	count := 0
	for _, snap := range e.workerHealth(t.ID) {
		if !snap.abnormal(now) {
			continue
		}
		e.workMu.Lock()
		run := e.work[snap.IntentID]
		wake := run != nil && !run.settling && !run.closing && run.action == "" &&
			(run.lastPatrol.IsZero() || now.Sub(run.lastPatrol) >= plannerPatrolCooldown)
		if wake {
			run.lastPatrol = now
		}
		e.workMu.Unlock()
		if wake {
			t.appendTrigger(agent.TriggerEvent{Kind: "patrol_alert", IntentID: snap.IntentID, Detail: healthLine(snap, now)})
			count++
		}
	}
	if count > 0 {
		t.Notify()
	}
	return count
}

func healthLine(h WorkerHealth, now time.Time) string {
	return fmt.Sprintf("#%d 耗时=%s 工具=%d/%d 写入=%d 新证据=%d 停滞=%d 连错=%d 错误类=%s",
		h.IntentID, now.Sub(h.StartedAt).Round(time.Second), h.ToolCalls, h.ToolBudget,
		h.MeaningfulWrites, h.EvidenceBatches, h.StagnantTurns, h.ConsecutiveErrs, h.LastErrorClass)
}

func (e *Engine) renderWorkerHealth(taskID string) string {
	var lines []string
	for _, snap := range e.workerHealth(taskID) {
		lines = append(lines, healthLine(snap, time.Now()))
	}
	if len(lines) == 0 {
		return ""
	}
	return "\n\n【运行中 Worker 体检】\n" + strings.Join(lines, "\n")
}

func (e *Engine) plannerPatrolLoop(ctx context.Context, t *Task) {
	ticker := time.NewTicker(plannerPatrolInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			e.patrolWorkers(t, now)
		}
	}
}
