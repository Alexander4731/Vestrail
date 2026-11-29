package agent

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"sync"

	"github.com/Alexander4731/Vestrail/db"
	"github.com/Alexander4731/Vestrail/kernel"
	"github.com/Autumn-27/norma/agentcore"
	"github.com/Autumn-27/norma/llm"
	actool "github.com/Autumn-27/norma/tool"
	"github.com/Autumn-27/norma/transcript"
)

type plannerEpochState struct {
	mu                                 sync.Mutex
	epoch, roundsInEpoch, lastInputTok int
	lastSuccessMaxNodeID               int64
	systemDigest                       string
	versions                           map[int64]int
	fieldHashes                        map[string]string
	session                            *agentcore.Session
	tools                              *ToolSet
	cleanup                            func()
	boundTools                         []actool.CoreTool
}

func (p *Planner) epochFor(id int64) *plannerEpochState {
	p.epochMu.Lock()
	defer p.epochMu.Unlock()
	if p.epochs == nil {
		p.epochs = map[int64]*plannerEpochState{}
	}
	if p.bootTag == "" {
		p.bootTag = transcript.NewSessionID()
	}
	st := p.epochs[id]
	if st == nil {
		st = &plannerEpochState{}
		p.epochs[id] = st
	}
	return st
}

func (st *plannerEpochState) close() {
	if st.session != nil {
		st.session.Close()
		st.session = nil
	}
	if st.cleanup != nil {
		st.cleanup()
		st.cleanup = nil
	}
	st.tools = nil
	st.versions = nil
	st.fieldHashes = nil
	st.roundsInEpoch = 0
	st.lastInputTok = 0
}

// Close releases idle epoch resources after the task loop exits.
func (p *Planner) Close() {
	p.epochMu.Lock()
	defer p.epochMu.Unlock()
	for _, st := range p.epochs {
		st.mu.Lock()
		st.close()
		st.mu.Unlock()
	}
	p.epochs = nil
}

func plannerOptionsDigest(opts agentcore.Options, def DeferredInfo, model string) string {
	names := append([]string(nil), def.Deferred...)
	sort.Strings(names)
	schemas := make([]any, 0, len(opts.Tools))
	for _, t := range opts.Tools {
		schemas = append(schemas, []any{t.Name(), t.Description(), t.Prompt(), t.InputSchema()})
	}
	// Keep the actual tool order as well as full schemas: the wire prefix must match.
	body, _ := json.Marshal([]any{opts.SystemPrompt, opts.DynamicBoundary, schemas, names, def.ContextRevision, model, opts.EnableWebFetch, opts.EnableWebSearch, opts.WebFetchProxy, opts.WebFetchCACert, opts.WebSearchBackend, opts.BraveSearchAPIKey, opts.TavilySearchAPIKey, opts.DeepSeekSearchBaseURL, opts.DeepSeekSearchAPIKey, opts.DeepSeekSearchModel, opts.WebSearchProxy, opts.Compaction, opts.NonStreaming, opts.MaxTokens})
	h := sha256.Sum256(body)
	return hex.EncodeToString(h[:])
}

func (st *plannerEpochState) rollover(digest string, final bool) bool {
	return st.session == nil || st.roundsInEpoch >= 8 || st.lastInputTok >= 48000 || st.systemDigest != digest || final || len(st.session.Messages()) == 0
}

var plannerHashTrackedKeys = []string{
	"goals", "hints", "cold_digests", "cold_digests_more",
	"coverage", "asset_counts", "check_coverage", "related_tasks",
}

func snapshotFieldHashes(overview map[string]any) map[string]string {
	hashes := make(map[string]string, len(plannerHashTrackedKeys))
	for _, key := range plannerHashTrackedKeys {
		value, exists := overview[key]
		if !exists {
			continue
		}
		data, err := json.Marshal(value)
		if err != nil {
			continue
		}
		digest := sha256.Sum256(data)
		hashes[key] = hex.EncodeToString(digest[:])
	}
	return hashes
}

func (t *ToolSet) plannerDeltaData(old, current map[int64]int, previousHashes, currentHashes map[string]string, overview map[string]any) (map[string]any, error) {
	changed := []int64{}
	removed := []int64{}
	for id, v := range current {
		if prev, ok := old[id]; !ok || prev != v {
			changed = append(changed, id)
		}
	}
	for id := range old {
		if _, ok := current[id]; !ok {
			removed = append(removed, id)
		}
	}
	sort.Slice(changed, func(i, j int) bool { return changed[i] < changed[j] })
	sort.Slice(removed, func(i, j int) bool { return removed[i] < removed[j] })
	out := map[string]any{"removed_node_ids": removed, "changed_total": len(changed)}
	// Active queues and counts stay current on every wake-up.
	for _, key := range []string{"frontier_open", "open_intents", "running_intents", "facts", "findings_total", "hints_resolved_total"} {
		if value, ok := overview[key]; ok {
			if key == "open_intents" || key == "running_intents" {
				if items, ok := value.([]map[string]any); ok {
					slim := make([]map[string]any, 0, len(items))
					for _, item := range items {
						copy := map[string]any{}
						for k, v := range item {
							copy[k] = v
						}
						copy["summary"] = truncRuneSummary(copy["summary"], 120)
						slim = append(slim, copy)
					}
					value = slim
				}
			}
			out[key] = value
		}
	}
	// Send heavy snapshots only when their content changes, including removal.
	for _, key := range plannerHashTrackedKeys {
		if currentHashes[key] == previousHashes[key] {
			continue
		}
		if value, exists := overview[key]; exists {
			out[key] = value
		} else {
			out[key] = nil
		}
	}
	selected := changed
	if len(selected) > 45 {
		out["omitted_changed_node_ids"] = selected[45:]
		selected = selected[:45]
	}
	nodes, err := t.ts.NodesByIDs(selected)
	if err != nil {
		return nil, err
	}
	items := []any{}
	for _, n := range nodes {
		var payload map[string]any
		_ = json.Unmarshal(n.Payload, &payload)
		if n.Kind == db.KindFact {
			item := kernel.ProjectFactCompact(n.ID, n.State, payload, 200)
			item["kind"] = n.Kind
			items = append(items, item)
			continue
		}
		summary := payload["summary"]
		if summary == nil {
			summary = payload["text"]
		}
		item := map[string]any{"id": n.ID, "kind": n.Kind, "state": n.State, "summary": truncRuneSummary(summary, 200)}
		if n.Kind == db.KindHint && n.State == "consumed" {
			item["state"] = "resolved"
		}
		if n.Kind == db.KindIntent {
			item["summary"] = truncRuneSummary(summary, 120)
		}
		items = append(items, item)
	}
	out["changed_nodes"] = items
	return out, nil
}

func (t *ToolSet) recentIncrementalSummary(afterNodeID int64) string {
	if afterNodeID <= 0 || t.ts == nil {
		return ""
	}
	facts, err := t.ts.ListByKind(db.KindFact, 40)
	if err != nil {
		return ""
	}
	var newFacts []map[string]any
	for _, n := range facts {
		if n.ID <= afterNodeID || n.State != "confirmed" {
			continue
		}
		var payload map[string]any
		_ = json.Unmarshal(n.Payload, &payload)
		newFacts = append(newFacts, kernel.ProjectFactCompact(n.ID, n.State, payload, 160))
		if len(newFacts) >= 20 {
			break
		}
	}
	if len(newFacts) == 0 {
		return ""
	}
	raw, err := json.Marshal(map[string]any{"since_node_id": afterNodeID, "new_confirmed_facts": newFacts})
	if err != nil {
		return ""
	}
	return "\n\n【自上次成功规划水位以来的新增确认事实摘要（避免重复全表 list_facts）】：\n" + string(raw)
}

func maxVersionNodeID(versions map[int64]int) int64 {
	var maxID int64
	for id := range versions {
		if id > maxID {
			maxID = id
		}
	}
	return maxID
}

// Merge only node versions represented in the actual input. An omitted delta
// stays pending, so the 45-node context limit cannot silently consume it.
func acknowledgePlannerNodes(previous, current map[int64]int, input any) map[int64]int {
	ack := make(map[int64]int, len(previous))
	for id, version := range previous {
		if _, exists := current[id]; exists {
			ack[id] = version
		}
	}
	data, _ := json.Marshal(input)
	var sections map[string]json.RawMessage
	_ = json.Unmarshal(data, &sections)
	// Asset, task, evidence and digest IDs inhabit other namespaces. Only these
	// top-level lists contain exploration nodes represented in the sent input.
	for _, key := range []string{"goals", "hints", "open_intents", "paused_intents", "running_intents", "finding_list", "recent_facts", "recent_done_intents", "changed_nodes"} {
		var nodes []struct {
			ID int64 `json:"id"`
		}
		if json.Unmarshal(sections[key], &nodes) != nil {
			continue
		}
		for _, node := range nodes {
			if version, exists := current[node.ID]; exists {
				ack[node.ID] = version
			}
		}
	}
	return ack
}

func (p *Planner) runEpoch(ctx context.Context, st *plannerEpochState, ts *db.ExplorationStore, tsx *ToolSet, opts agentcore.Options, def DeferredInfo, cleanup func(), digest string, inputLead, inputEnd string, overview map[string]any, versions map[int64]int, triggers []TriggerEvent, emit func(db.Activity)) (bool, string, error, bool) {
	if st.lastSuccessMaxNodeID == 0 && ts != nil {
		if saved, err := ts.LoadPlannerInputVersions(); err == nil && len(saved) > 0 {
			st.lastSuccessMaxNodeID = maxVersionNodeID(saved)
		}
	}
	currentHashes := snapshotFieldHashes(overview)
	fresh := st.rollover(digest, taskClockFrom(ctx).Final)
	runOnce := func(forceFresh bool) (bool, string, error, bool) {
		if forceFresh {
			st.close()
			st.epoch++
			opts.SessionID = fmt.Sprintf("exp%d-planner-%s-ep%d", ts.ID(), p.bootTag, st.epoch)
			st.session = newAgentSession(opts)
			st.boundTools = opts.Tools
			st.tools = tsx
			st.cleanup = cleanup
			st.systemDigest = digest
		} else {
			st.session.UpdateRunOptions(opts)
		}
		st.tools.GoalMet, st.tools.Reason = false, ""
		situation := renderGraphOverview(overview)
		acknowledged := acknowledgePlannerNodes(nil, versions, overview)
		if forceFresh {
			situation += tsx.recentIncrementalSummary(st.lastSuccessMaxNodeID)
		} else {
			delta, e := tsx.plannerDeltaData(st.versions, versions, st.fieldHashes, currentHashes, overview)
			if e != nil {
				st.close()
				return false, "", e, false
			}
			data, _ := json.Marshal(delta)
			acknowledged = acknowledgePlannerNodes(st.versions, versions, delta)
			situation = "\n\n【本轮增量态势（包括既有节点变更）】：\n" + string(data)
		}
		input := inputLead + renderTriggers(ts, triggers) + situation + inputEnd
		_, _, runErr := captureRunSession(ctx, st.session, opts.Transcript, input, func(a db.Activity) {
			if emit != nil {
				a.Worker = "planner"
				emit(a)
			}
		})
		if tokens := st.session.LastInputTokens(); tokens > 0 {
			st.lastInputTok = tokens
		}
		met, reason := st.tools.GoalMet, st.tools.Reason
		st.roundsInEpoch++
		if runErr == nil && ctx.Err() == nil {
			if err := ts.SavePlannerInputVersions(acknowledged); err != nil {
				st.close()
				return false, "", fmt.Errorf("persist planner input cursor: %w", err), forceFresh
			}
			// Acknowledge only the input snapshot, never concurrent worker writes.
			st.versions = acknowledged
			st.fieldHashes = currentHashes
			if m := maxVersionNodeID(acknowledged); m > st.lastSuccessMaxNodeID {
				st.lastSuccessMaxNodeID = m
			}
		}
		retained := forceFresh
		if runErr != nil || ctx.Err() != nil || taskClockFrom(ctx).Final {
			st.close()
		}
		return met, reason, runErr, retained
	}

	met, reason, err, retained := runOnce(fresh)
	// Self-healing sticky session: if a reused multi-round epoch fails (e.g. stale
	// thinking signature or corrupted delta history) while the parent context is
	// still alive, discard the tainted epoch and retry once on a clean fresh session.
	if !fresh && err != nil && ctx.Err() == nil && !taskClockFrom(ctx).Final && !llm.IsLocalRequestError(err) {
		tsx.GoalMet, tsx.Reason = false, ""
		return runOnce(true)
	}
	return met, reason, err, retained
}

func (st *plannerEpochState) sessionTools() []actool.CoreTool { return st.boundTools }

func (p *Planner) CloseEpoch(expID int64) {
	p.epochMu.Lock()
	st := p.epochs[expID]
	p.epochMu.Unlock()
	if st != nil {
		st.mu.Lock()
		defer st.mu.Unlock()
		st.close()
	}
}

func providerCacheIdentity(prov any) string {
	if p, ok := prov.(interface{ CacheIdentity() string }); ok {
		return p.CacheIdentity()
	}
	return fmt.Sprintf("%T:%p", prov, prov)
}
