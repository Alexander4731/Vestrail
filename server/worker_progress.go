package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/Alexander4731/Vestrail/agent"
	"github.com/Alexander4731/Vestrail/kernel"
)

type failedToolAttempt struct{ failures, warnings int }

// Per-intent, shared across model retries, bounded memory, no command text kept.
// Combines three orthogonal guards:
//   - Track A: repeated identical tool failures (3 warn + 3 stop)
//   - Track B: semantic stagnation (EvidenceBatch-first, input-aware fingerprint without digit wiping) (F18/F19)
//   - Track C: optional per-intent max_tool_calls enforcement with write-back reserve (F17)
type stuckStep struct {
	fp    [32]byte
	errFP [32]byte
	isErr bool
}

type workerFailureGuard struct {
	operatorCategory, operatorHost         string
	operatorCount                          int
	operatorRequest                        func(string, string)
	hasCredential                          func(string) bool
	consecutiveErrs                        int
	lastErrorClass                         string
	lastProgressAt                         time.Time
	mu                                     sync.Mutex
	entries                                map[[32]byte]failedToolAttempt
	order                                  [][32]byte
	cancel                                 context.CancelCauseFunc
	progress                               bool
	probeTurns, stagnantTurns, settleGrace int
	steered                                bool
	recentFPs                              [][32]byte
	coverage                               *kernel.CoverageTracker
	coveredDelta                           int64
	baselineBatches                        []kernel.EvidenceBatch
	validBatches                           []kernel.EvidenceBatch
	settlementRequester                    func(kernel.TerminationCode)
	requestedCode                          kernel.TerminationCode

	// Per-intent tool budget (F17): 0 = unlimited. Write-back tools are never counted or blocked.
	maxProbeTools    int
	maxProbeToolsFn  func() (int, string)
	healthToolBudget int
	probeToolCount   int
	totalToolCalls   int
	meaningfulWrites int
	leaseExtended    bool
	hitBudgetLimit   int
	hitBudgetSource  string
	stuckWindow      []stuckStep
	cycleSteered     bool
}

func newWorkerFailureGuard(cancel context.CancelCauseFunc) *workerFailureGuard {
	return newWorkerFailureGuardWithBudget(cancel, 0)
}

func newWorkerFailureGuardWithBudget(cancel context.CancelCauseFunc, maxProbeTools int) *workerFailureGuard {
	return &workerFailureGuard{
		entries:          map[[32]byte]failedToolAttempt{},
		coverage:         kernel.NewCoverageTracker(""),
		cancel:           cancel,
		progress:         agent.OptimizationEnabled("VESTRAIL_OPT_PROGRESS_GUARD"),
		maxProbeTools:    max(0, maxProbeTools),
		healthToolBudget: max(0, maxProbeTools),
	}
}

func (g *workerFailureGuard) seedCoverage(scope string, batches []kernel.EvidenceBatch) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.coverage = kernel.NewCoverageTracker(scope)
	g.coverage.Seed(batches)
	g.baselineBatches = append([]kernel.EvidenceBatch(nil), batches...)
	g.coveredDelta = 0
}

func (g *workerFailureGuard) addInputCoverage(batches []kernel.EvidenceBatch) {
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, batch := range batches {
		if g.coverage.Add(batch) > 0 {
			g.baselineBatches = append(g.baselineBatches, batch)
		}
	}
}

func (g *workerFailureGuard) evidenceBatches(baselineOnly bool) []kernel.EvidenceBatch {
	g.mu.Lock()
	defer g.mu.Unlock()
	batches := append([]kernel.EvidenceBatch(nil), g.baselineBatches...)
	if !baselineOnly {
		batches = append(batches, g.validBatches...)
	}
	return batches
}

func (g *workerFailureGuard) coverageDelta() int64 {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.coveredDelta
}

func (g *workerFailureGuard) setSettlementRequester(fn func(kernel.TerminationCode)) {
	g.mu.Lock()
	g.settlementRequester = fn
	g.mu.Unlock()
}

func (g *workerFailureGuard) setMaxProbeToolsResolver(fn func() (int, string)) {
	g.mu.Lock()
	g.maxProbeToolsFn = fn
	g.mu.Unlock()
}

func (g *workerFailureGuard) effectiveMaxProbeTools(name string) (int, string) {
	// Exempt tools must remain available even while configuration I/O is slow.
	if progressWrite(name) || readOnlyProgressTool(name) {
		return 0, ""
	}
	g.mu.Lock()
	resolver, fallback := g.maxProbeToolsFn, g.maxProbeTools
	g.mu.Unlock()
	// The resolver may refresh configuration from PostgreSQL. State readers and
	// tool-result callbacks must not wait for that I/O while holding g.mu.
	if resolver != nil {
		limit, src := resolver()
		return max(0, limit), src
	}
	if fallback > 0 {
		return fallback, "intent"
	}
	return 0, ""
}

func (g *workerFailureGuard) budgetHitInfo() (limit int, used int, source string) {
	if g == nil {
		return 0, 0, ""
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.hitBudgetLimit, g.probeToolCount, g.hitBudgetSource
}

func (g *workerFailureGuard) requestedTerminationCode() kernel.TerminationCode {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.requestedCode
}

func (g *workerFailureGuard) requestSettlement(code kernel.TerminationCode) {
	g.mu.Lock()
	if g.requestedCode != "" {
		g.mu.Unlock()
		return
	}
	g.requestedCode = code
	fn := g.settlementRequester
	g.mu.Unlock()
	if fn != nil {
		fn(code)
	} else if g.cancel != nil {
		switch code {
		case kernel.TermNoProgress:
			g.cancel(agent.AbortNoProgressStagnation)
		case kernel.TermRepeatedToolFailure:
			g.cancel(agent.AbortRepeatedToolFailure)
		}
	}
}

func (g *workerFailureGuard) stats() (toolCalls int, batches []kernel.EvidenceBatch) {
	if g == nil {
		return 0, nil
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if len(g.validBatches) > 0 {
		batches = append([]kernel.EvidenceBatch(nil), g.validBatches...)
	}
	return g.totalToolCalls, batches
}

func canonicalInputBytes(input []byte) []byte {
	var value any
	decoder := json.NewDecoder(bytes.NewReader(input))
	decoder.UseNumber()
	if decoder.Decode(&value) == nil {
		if canonical, err := json.Marshal(value); err == nil {
			return canonical
		}
	}
	return input
}

func toolAttemptKey(name string, input []byte) [32]byte {
	canon := canonicalInputBytes(input)
	h := sha256.New()
	h.Write([]byte(name))
	h.Write([]byte{0})
	h.Write(canon)
	var key [32]byte
	copy(key[:], h.Sum(nil))
	return key
}

func (g *workerFailureGuard) checkBeforeLocked(name string, input []byte, reserve bool, limit int, src string) (bool, string, func()) {
	// Write-back tools are always permitted so conclusions and checkpoints are never lost.
	if progressWrite(name) {
		return false, "", nil
	}
	// Intent estimates may receive one extension; operator-specified caps are hard.
	if !readOnlyProgressTool(name) {
		g.healthToolBudget = limit
	}
	if !readOnlyProgressTool(name) && limit > 0 {
		effectiveCap := limit
		if src == "intent" && g.leaseExtended {
			effectiveCap = limit + max(1, limit/2)
		} else if src == "intent" && g.probeToolCount >= limit && (g.coveredDelta > 0 || g.meaningfulWrites > 0) {
			g.leaseExtended = true
			effectiveCap = limit + max(1, limit/2)
		}
		if g.probeToolCount >= effectiveCap {
			g.hitBudgetLimit = effectiveCap
			g.hitBudgetSource = src
			return true, fmt.Sprintf("【工具预算已达上限】本意图限定最多 %d 次探测/操作工具调用，当前已用完。请立即使用 record_fact / report_finding / insert_assets 写回已有结论与断点，并调用 finish_work 结束。", effectiveCap), nil
		}
	}
	// Track B: semantic stagnation guard.
	if g.progress && progressProbe(name) {
		if g.stagnantTurns >= 23 {
			g.settleGrace++
			return true, "【无进展收尾】探测持续没有新信息，请立即写回已验证结论并总结结束。写回工具仍然开放。", nil
		}
		if g.stagnantTurns >= 15 && !g.steered {
			g.steered = true
			return true, "【进展纠偏】近期探测结果重复，请验证前提、换一种有依据的方法，或写回已有结论后结束。本次探测未执行。", nil
		}
		if !g.cycleSteered && g.hasAlternatingCycleOrErrorLoopLocked() {
			g.cycleSteered = true
			return true, "【循环纠偏】检测到最近工具调用陷入 A↔B 往返循环或连续同类报错，本次重复路径已拦截。请检查报错根因、调整请求前提或参数机理，若确无新进展请写回事实并调用 finish_work 交回。", nil
		}
	}
	// Track A: repeated identical tool failure guard.
	key := toolAttemptKey(name, input)
	entry := g.entries[key]
	if entry.failures < 3 {
		var rollback func()
		if reserve && !readOnlyProgressTool(name) {
			g.probeToolCount++
			var rolledBack bool
			rollback = func() {
				g.mu.Lock()
				if !rolledBack && g.probeToolCount > 0 {
					rolledBack = true
					g.probeToolCount--
				}
				g.mu.Unlock()
			}
		}
		return false, "", rollback
	}
	entry.warnings++
	g.entries[key] = entry
	return true, "【重复失败纠偏】同一工具及参数已经失败三次，本次未执行。请读取已有结果、验证缺失前提、采用不同方法，或写回真实失败依据并交回规划者；不要重复同一操作。", nil
}

// reserveBefore atomically checks all guards AND reserves one probe slot under g.mu
// so concurrent tool calls in the same turn cannot race past maxProbeTools. If a
// downstream hook blocks the call, the caller invokes rollback() to return the slot.
func (g *workerFailureGuard) reserveBefore(name string, input []byte) (bool, string, func()) {
	limit, source := g.effectiveMaxProbeTools(name)
	g.mu.Lock()
	blocked, reason, rollback := g.checkBeforeLocked(name, input, true, limit, source)
	hitToolBudget := blocked && g.hitBudgetLimit > 0 && strings.HasPrefix(reason, "【工具预算已达上限】")
	stopNoProgress := blocked && strings.HasPrefix(reason, "【无进展收尾】") && g.settleGrace >= 3
	stopRepeatFail := false
	if blocked && strings.HasPrefix(reason, "【重复失败纠偏】") {
		key := toolAttemptKey(name, input)
		stopRepeatFail = g.entries[key].warnings >= 3
	}
	g.mu.Unlock()
	switch {
	case hitToolBudget:
		g.requestSettlement(kernel.TermBudgetRun)
	case stopNoProgress:
		g.requestSettlement(kernel.TermNoProgress)
	case stopRepeatFail:
		g.requestSettlement(kernel.TermRepeatedToolFailure)
	}
	return blocked, reason, rollback
}

func (g *workerFailureGuard) before(name string, input []byte) (bool, string) {
	limit, source := g.effectiveMaxProbeTools(name)
	g.mu.Lock()
	blocked, reason, _ := g.checkBeforeLocked(name, input, false, limit, source)
	hitToolBudget := blocked && g.hitBudgetLimit > 0 && strings.HasPrefix(reason, "【工具预算已达上限】")
	stopNoProgress := blocked && strings.HasPrefix(reason, "【无进展收尾】") && g.settleGrace >= 3
	stopRepeatFail := false
	if blocked && strings.HasPrefix(reason, "【重复失败纠偏】") {
		key := toolAttemptKey(name, input)
		stopRepeatFail = g.entries[key].warnings >= 3
	}
	g.mu.Unlock()
	switch {
	case hitToolBudget:
		g.requestSettlement(kernel.TermBudgetRun)
	case stopNoProgress:
		g.requestSettlement(kernel.TermNoProgress)
	case stopRepeatFail:
		g.requestSettlement(kernel.TermRepeatedToolFailure)
	}
	return blocked, reason
}

func (g *workerFailureGuard) after(name string, input []byte, isError bool, result ...[]byte) {
	key := toolAttemptKey(name, input)
	request := false
	var ask func()
	g.mu.Lock()
	defer func() {
		g.mu.Unlock()
		if ask != nil {
			ask()
		}
		if request {
			g.requestSettlement(kernel.TermNoProgress)
		}
	}()
	if progressProbe(name) && len(result) > 0 && g.operatorRequest != nil {
		category, host := operatorFailure(input, unwrapToolResult(result[0]))
		if category != "" && category == g.operatorCategory && host == g.operatorHost {
			g.operatorCount++
		} else {
			g.operatorCategory, g.operatorHost, g.operatorCount = category, host, 1
		}
		if category != "" {
			g.lastErrorClass = category
		}
		if category != "" && g.operatorCount == 3 {
			callback, credentials := g.operatorRequest, g.hasCredential
			ask = func() {
				if category != "auth_required" || credentials == nil || !credentials(host) {
					callback(category, host)
				}
			}
		}
	}
	g.totalToolCalls++
	if isError {
		g.consecutiveErrs++
		g.lastErrorClass = "tool_error"
	} else {
		g.consecutiveErrs = 0
		g.lastErrorClass = ""
	}
	if g.operatorCategory != "" && g.operatorCount > 0 {
		g.lastErrorClass = g.operatorCategory
	}
	previousWrites, previousBatches := g.meaningfulWrites, len(g.validBatches)
	defer func() {
		if g.meaningfulWrites > previousWrites || len(g.validBatches) > previousBatches {
			g.lastProgressAt = time.Now()
		}
	}()
	if len(result) > 0 {
		unwrapped := unwrapToolResult(result[0])
		if g.progress && progressWrite(name) && !isError && meaningfulWrite(unwrapped) {
			g.meaningfulWrites++
			g.stagnantTurns = 0
			g.steered = false
			g.cycleSteered = false
			g.settleGrace = 0
		} else if progressWrite(name) && !isError && meaningfulWrite(unwrapped) {
			g.meaningfulWrites++
		}
		if !progressWrite(name) {
			step := stuckStep{
				fp:    responseFingerprintWithInput(name, input, unwrapped, isError),
				isErr: isError,
			}
			if isError {
				normErr := bytes.TrimSpace(unwrapped)
				if len(normErr) > 120 {
					normErr = normErr[:120]
				}
				step.errFP = sha256.Sum256(normErr)
			}
			if len(g.stuckWindow) == 8 {
				g.stuckWindow = g.stuckWindow[1:]
			}
			g.stuckWindow = append(g.stuckWindow, step)
		}
		if g.progress && progressWrite(name) && name != "finish_work" && (isError || !meaningfulWrite(unwrapped)) {
			g.stagnantTurns++
			if g.stagnantTurns >= 23 && g.requestedCode == "" {
				request = true
			}
		}
		if progressProbe(name) {
			g.probeTurns++
			batches := kernel.ExtractEvidenceBatches(string(unwrapped))
			if len(batches) > 0 {
				// Structured EvidenceBatch path (F19/F27): valid unseen coverage resets stagnation;
				// invalid batches (valid=false or precondition_ok=false) never count as progress.
				newValidCoverage := false
				for _, b := range batches {
					if err := kernel.ValidateBatch(b); err != nil {
						continue
					}
					if !isError {
						if delta := g.coverage.Add(b); delta > 0 {
							g.coveredDelta += delta
							g.validBatches = append(g.validBatches, b)
							newValidCoverage = true
						}
					}
				}
				if g.progress && !isError && newValidCoverage {
					g.stagnantTurns = 0
					g.steered = false
					g.settleGrace = 0
				} else if g.progress && g.probeTurns > 25 {
					g.stagnantTurns++
				}
			} else if g.progress {
				fp := responseFingerprintWithInput(name, input, unwrapped, isError)
				seen := false
				for _, old := range g.recentFPs {
					if old == fp {
						seen = true
						break
					}
				}
				if g.probeTurns > 25 {
					if !isError && !seen {
						g.stagnantTurns = 0
						g.steered = false
						g.settleGrace = 0
					} else {
						g.stagnantTurns++
					}
				}
				if !seen {
					if len(g.recentFPs) == 12 {
						g.recentFPs = g.recentFPs[1:]
					}
					g.recentFPs = append(g.recentFPs, fp)
				}
			}
		}
	}
	entry, exists := g.entries[key]
	if !isError {
		// Retain its bounded slot but clear counts, so a success permits later calls.
		if exists {
			g.entries[key] = failedToolAttempt{}
		}
		return
	}
	if !exists {
		if len(g.order) == 32 {
			delete(g.entries, g.order[0])
			g.order = g.order[1:]
		}
		g.order = append(g.order, key)
	}
	entry.failures++
	g.entries[key] = entry
}

func (g *workerFailureGuard) hasAlternatingCycleOrErrorLoopLocked() bool {
	n := len(g.stuckWindow)
	if n >= 4 {
		// Pattern 1: A -> B -> A -> B alternating identical tool+output loop.
		s1, s2, s3, s4 := g.stuckWindow[n-4], g.stuckWindow[n-3], g.stuckWindow[n-2], g.stuckWindow[n-1]
		if s1.fp == s3.fp && s2.fp == s4.fp && s1.fp != s2.fp {
			return true
		}
		// Pattern 2: 4 consecutive errors with the exact same normalized error prefix across tools.
		if s1.isErr && s2.isErr && s3.isErr && s4.isErr && s1.errFP == s2.errFP && s2.errFP == s3.errFP && s3.errFP == s4.errFP {
			return true
		}
	}
	return false
}

func readOnlyProgressTool(name string) bool {
	switch name {
	case "ask_operator", "Read", "Grep", "Glob", "LS", "TodoWrite", "Write", "Edit", "MultiEdit",
		"Skill", "SearchExtraTools",
		"list_facts", "node_detail", "list_assets", "get_worker_trace", "get_worker_output",
		"traffic_search", "traffic_get", "traffic_blob",
		"shell_read", "shell_list", "shell_close",
		"oast_poll", "create_coverage_plan", "list_coverage_checks", "record_coverage_check",
		"list_credentials", "record_credential":
		return true
	}
	return false
}

func (g *workerFailureGuard) recordAdmittedProbe(name string) {
	if progressWrite(name) || readOnlyProgressTool(name) {
		return
	}
	g.mu.Lock()
	g.probeToolCount++
	g.mu.Unlock()
}

func progressProbe(name string) bool {
	return name == "Bash" || name == "RunScript" || name == "WebFetch" || name == "auth_matrix_replay" || name == "http_diff_verify"
}
func progressWrite(name string) bool {
	return name == "record_fact" || name == "report_finding" || name == "insert_assets" || name == "finish_work"
}

// unwrapToolResult unwraps the JSON string wrapper added by norma/harness PostToolUse
// (`json.Marshal(res.Flatten())`) so downstream parsers see the real tool output (F18).
func unwrapToolResult(raw []byte) []byte {
	var unwrapped string
	if json.Unmarshal(raw, &unwrapped) == nil {
		return []byte(unwrapped)
	}
	return raw
}

var recordedTextIDRE = regexp.MustCompile(`^(?:fact|finding)\s+recorded:\s*([1-9][0-9]*)`)

// meaningfulWrite returns true ONLY when a write tool actually persisted at least
// one new/valid object (F18). Empty arrays/zero counts/all-error batches return false.
func meaningfulWrite(result []byte) bool {
	raw := bytes.TrimSpace(unwrapToolResult(result))
	if len(raw) == 0 {
		return false
	}
	jsonRaw := raw
	if index := bytes.IndexByte(raw, '{'); index > 0 {
		jsonRaw = raw[index:]
	}
	var envelope map[string]json.RawMessage
	if json.Unmarshal(jsonRaw, &envelope) == nil {
		if value, ok := envelope["first_written_this_run"]; ok {
			var ids []int64
			return json.Unmarshal(value, &ids) == nil && len(ids) > 0
		}
		for _, key := range []string{"research_gain", "gain"} {
			if value, ok := envelope[key]; ok {
				var gain kernel.ResearchGain
				return json.Unmarshal(value, &gain) == nil && (gain.Evidence > 0 || gain.Coverage > 0 || gain.Artifacts > 0)
			}
		}
	}
	if recordedTextIDRE.Match(raw) {
		return true
	}
	var data map[string]any
	if json.Unmarshal(raw, &data) != nil {
		return false
	}
	if results, ok := data["results"].([]any); ok {
		for _, value := range results {
			if item, ok := value.(map[string]any); ok {
				if id, ok := item["id"].(float64); ok && id > 0 {
					return true
				}
			}
		}
		return false
	}
	if ids, ok := data["ids"].([]any); ok {
		for _, id := range ids {
			if n, ok := id.(float64); ok && n > 0 {
				return true
			}
		}
		return false
	}
	for _, key := range []string{"inserted", "added", "created", "id", "finding_node_id", "node_id"} {
		if n, ok := data[key].(float64); ok {
			return n > 0
		}
	}
	return false
}

// normalizedResponse strips volatile timestamps, UUIDs, long hex tokens, latency jitter,
// and >=8-digit nonces/epoch numbers while PRESERVING 1–7 digit numbers (ports, ranges,
// batch offsets, counts) so distinct negative coverage slices never collide (F19).
func normalizedResponse(data []byte) []byte {
	return kernel.NormalizeObservation(data)
}

func responseFingerprint(name string, result []byte, isError bool) [32]byte {
	return responseFingerprintWithInput(name, nil, result, isError)
}

// responseFingerprintWithInput hashes tool name, error flag, normalized input signature,
// and normalized full output so distinct valid negative ranges do not collide
// while repeated noise with changing timestamps still matches (F19).
func responseFingerprintWithInput(name string, input []byte, result []byte, isError bool) [32]byte {
	h := sha256.New()
	h.Write([]byte(name))
	h.Write([]byte{0})
	if isError {
		h.Write([]byte{1})
	} else {
		h.Write([]byte{0})
	}
	h.Write([]byte{0})
	if len(input) > 0 {
		h.Write(normalizedResponse(canonicalProbeInput(name, input)))
	}
	h.Write([]byte{0})
	clean := normalizedResponse(bytes.TrimSpace(result))
	// Hash full normalized output (capped only against extreme multi-MB blobs) so
	// mid-log result differences are not ignored.
	const maxHashBytes = 64 * 1024
	if len(clean) > maxHashBytes {
		h.Write(clean[:maxHashBytes/2])
		h.Write([]byte{0})
		h.Write(clean[len(clean)-maxHashBytes/2:])
	} else {
		h.Write(clean)
	}
	var fp [32]byte
	copy(fp[:], h.Sum(nil))
	return fp
}

func formatReceiptSummary(r kernel.RunReceipt) string {
	return strings.TrimSpace(fmt.Sprintf("state=%s term=%s delivery=%s tools=%d facts=%d assets=%d findings=%d batches=%d",
		r.SettledState, r.TerminationCode, r.DeliveryStatus, r.ToolCalls, r.FactsWritten, r.AssetsWritten, r.FindingsWritten, len(r.ValidBatches)))
}

// canonicalProbeInput ignores unquoted shell comments while retaining quoted targets.
func canonicalProbeInput(name string, input []byte) []byte {
	if name != "Bash" {
		return canonicalInputBytes(input)
	}
	var parameters map[string]any
	if json.Unmarshal(input, &parameters) != nil {
		return canonicalInputBytes(input)
	}
	command, ok := parameters["command"].(string)
	if !ok {
		return canonicalInputBytes(input)
	}
	var clean strings.Builder
	var quote rune
	escaped, comment := false, false
	previous := rune(' ')
	for _, character := range command {
		if comment {
			if character == '\n' {
				comment = false
				clean.WriteRune(character)
			}
		} else if escaped {
			clean.WriteRune(character)
			escaped = false
		} else if character == '\\' && quote != '\'' {
			clean.WriteRune(character)
			escaped = true
		} else if quote != 0 {
			clean.WriteRune(character)
			if character == quote {
				quote = 0
			}
		} else if character == '\'' || character == '"' || character == '`' {
			quote = character
			clean.WriteRune(character)
		} else if character == '#' && (previous == ' ' || previous == '\t' || previous == '\n') {
			comment = true
		} else {
			clean.WriteRune(character)
		}
		previous = character
	}
	parameters["command"] = strings.TrimSpace(clean.String())
	canonical, err := json.Marshal(parameters)
	if err != nil {
		return canonicalInputBytes(input)
	}
	return canonical
}
