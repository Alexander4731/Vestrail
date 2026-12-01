package server

import (
	"fmt"
	"strconv"
	"time"
)

// Configuration is shared by all task loops. Hot updates explicitly invalidate
// this snapshot; a one-second TTL also picks up edits made outside the HTTP API.
// Usage is deliberately excluded: the database remains its only authority.
type globalBudgetSnapshot struct {
	workerTurns, workerSecs, plannerTurns, plannerSecs int
	goalsTurns, goalsSecs                              int
	workerTools, workers                               int
	workerTokens, taskTokens                           int64
	ignoreIntent                                       bool
	err                                                error
}

func (e *Engine) globalBudgetConfig() globalBudgetSnapshot {
	defaults := globalBudgetSnapshot{plannerTurns: 8, workerSecs: 1200, plannerSecs: 1200, goalsTurns: defaultGoalsMaxTurns, goalsSecs: 1200, workers: defaultWorkers, ignoreIntent: true}
	if e == nil || e.m == nil {
		return defaults
	}
	e.budgetConfigMu.Lock()
	if !e.budgetConfigAt.IsZero() && time.Since(e.budgetConfigAt) < time.Second {
		cached := e.budgetConfig
		e.budgetConfigMu.Unlock()
		return cached
	}
	e.budgetConfigMu.Unlock()
	finish := e.budgetConfigIO.begin()
	defer finish()
	for {
		e.budgetConfigMu.Lock()
		if !e.budgetConfigAt.IsZero() && time.Since(e.budgetConfigAt) < time.Second {
			cached := e.budgetConfig
			e.budgetConfigMu.Unlock()
			return cached
		}
		generation := e.budgetConfigGeneration
		e.budgetConfigMu.Unlock()
		out := e.readGlobalBudgetConfig(defaults)
		e.budgetConfigMu.Lock()
		// A concurrent settings write invalidates the in-flight read. Reload before
		// publishing it so old limits cannot overwrite a newer configuration.
		if generation != e.budgetConfigGeneration {
			e.budgetConfigMu.Unlock()
			continue
		}
		if out.err != nil && !e.budgetConfigAt.IsZero() {
			previous := e.budgetConfig
			previous.err = out.err
			out = previous
		}
		e.budgetConfig, e.budgetConfigAt = out, time.Now()
		e.budgetConfigMu.Unlock()
		return out
	}
}

func (e *Engine) readGlobalBudgetConfig(defaults globalBudgetSnapshot) globalBudgetSnapshot {
	out := defaults
	if e.m.pg != nil {
		for _, key := range []string{"worker", "planner", "goals"} {
			a, err := e.m.pg.GetAgentByKey(key)
			if err != nil {
				out.err = err
				break
			}
			if a == nil {
				continue
			}
			if key == "worker" {
				out.workerTurns, out.workerSecs = a.MaxTurns, a.RunSecs
			} else if key == "planner" {
				out.plannerTurns, out.plannerSecs = a.MaxTurns, a.RunSecs
			} else {
				out.goalsSecs = a.RunSecs
			}
		}
		values, err := e.m.pg.GetSettings([]string{settingWorkerMaxToolCalls, settingWorkerTokenBudget, settingTaskTokenBudget, settingWorkers, settingIgnoreIntentToolCap, settingGoalsMaxTurns})
		if err != nil {
			out.err = err
		}
		read := func(key string, fallback int64) int64 {
			raw, ok := values[key]
			if !ok {
				return fallback
			}
			value, err := strconv.ParseInt(raw, 10, 64)
			if err != nil || value < 0 {
				out.err = fmt.Errorf("invalid budget setting %s", key)
				return fallback
			}
			return value
		}
		out.workerTools = int(read(settingWorkerMaxToolCalls, 0))
		out.goalsTurns = int(read(settingGoalsMaxTurns, defaultGoalsMaxTurns))
		out.workerTokens, out.taskTokens = read(settingWorkerTokenBudget, 0), read(settingTaskTokenBudget, 0)
		out.workers = max(1, int(read(settingWorkers, int64(defaultWorkers))))
		if raw, ok := values[settingIgnoreIntentToolCap]; ok {
			value, err := strconv.ParseBool(raw)
			if err != nil {
				out.err = err
			} else {
				out.ignoreIntent = value
			}
		}
	}
	return out
}
