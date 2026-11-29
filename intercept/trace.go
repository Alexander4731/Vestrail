package intercept

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"log"
	"os"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/Alexander4731/Vestrail/db"
	"github.com/Autumn-27/norma/tool"
	"github.com/Autumn-27/norma/transcript"
)

const (
	contextLimit = 24
	entryLimit   = 8 * 1024
	promptLimit  = 32 * 1024
	outputLimit  = 64 * 1024
)

type traceKey struct{}
type callKey struct{}
type rawCallInputKey struct{}

// RawToolInput returns the original arguments captured before review rendering.
func RawToolInput(ctx context.Context) []byte {
	input, _ := ctx.Value(rawCallInputKey{}).([]byte)
	return append([]byte(nil), input...)
}

type intentKey struct{}

func WithIntent(ctx context.Context, id int64) context.Context {
	return context.WithValue(ctx, intentKey{}, id)
}

func intentFromCtx(ctx context.Context) int64 {
	id, _ := ctx.Value(intentKey{}).(int64)
	return id
}

type completion func(status, output string, truncated bool)

type tracedCall struct {
	key           string
	audit         db.InterceptAudit
	claimed       bool
	ambiguous     bool
	complete      []completion
	streamDone    bool
	executorOwned bool
	receipts      []tool.ExecutionObserver
}

// Trace belongs to ONE Prompt invocation. Wrapped tools supply their execution
// ID; SDK-owned pre-hooks fall back to matching exactly one outstanding event.
// Never guess between identical requests when the actual ID is unavailable.
type Trace struct {
	mu      sync.Mutex
	runID   string
	user    string
	userCut bool
	entries []db.InterceptContextEntry
	cut     bool
	calls   map[string]*tracedCall
	store   *transcript.Store
}

func WithTrace(ctx context.Context, user string, prior []db.InterceptContextEntry) (context.Context, *Trace) {
	t := &Trace{runID: rand.Text(), calls: make(map[string]*tracedCall)}
	t.user, t.userCut = bounded(user, promptLimit)
	for _, e := range prior {
		t.append(e)
	}
	ctx = context.WithValue(ctx, traceKey{}, t)
	return tool.WithExecutionObserver(ctx, t.observeExecution), t
}

// UseTranscript supplies the existing SDK log for recording the exact position
// at which the pending assistant/tool-result pair will be appended.
func (t *Trace) UseTranscript(store *transcript.Store) { t.store = store }

func (t *Trace) append(e db.InterceptContextEntry) {
	var cut bool
	e.Text, cut = bounded(e.Text, entryLimit)
	e.Truncated = e.Truncated || cut
	t.cut = t.cut || e.Truncated
	t.entries = append(t.entries, e)
	if len(t.entries) > contextLimit {
		t.entries = append([]db.InterceptContextEntry(nil), t.entries[len(t.entries)-contextLimit:]...)
		t.cut = true
	}
}

func (t *Trace) Append(e db.InterceptContextEntry) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.append(e)
}

func (t *Trace) Start(id, tool string, input []byte) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.calls[id] = &tracedCall{key: tool + ":" + digestInput(input), audit: db.InterceptAudit{
		RunID: t.runID, ToolUseID: id, Correlation: "exact", InputDigest: digestInput(input),
		TranscriptTool: tool,
		UserMessage:    t.user, UserTruncated: t.userCut, CapturedAt: time.Now().UTC(),
		Context: append([]db.InterceptContextEntry{}, t.entries...), ContextTruncated: t.cut,
	}}
	t.append(db.InterceptContextEntry{Kind: "tool_use", Tool: tool, ToolUseID: id, Text: string(input)})
}

// WithExecutionCall binds the SDK's actual call ID before running its review.
// Matching only name+arguments is ambiguous for concurrent identical calls.
// Nested ExecuteExtraTool calls keep the outer transcript identity, so recovery
// can still verify the exact recorded pair without guessing from tool arguments.
func WithExecutionCall(ctx context.Context, id string) context.Context {
	t, _ := ctx.Value(traceKey{}).(*Trace)
	if t == nil || id == "" {
		return ctx
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if c := t.calls[id]; c != nil {
		c.claimed = true
		return context.WithValue(ctx, callKey{}, c.audit)
	}
	return ctx
}

// WithCall claims the event before model review starts, so subsequent tools
// cannot change this approval's context while the judge is running.
func WithCall(ctx context.Context, tool string, input []byte) context.Context {
	ctx = context.WithValue(ctx, rawCallInputKey{}, append([]byte(nil), input...))
	ctx = withSDKExecutionCall(ctx)
	if _, claimed := ctx.Value(callKey{}).(db.InterceptAudit); claimed {
		return ctx
	}
	t, _ := ctx.Value(traceKey{}).(*Trace)
	a := db.InterceptAudit{Correlation: "unavailable", InputDigest: digestInput(input), CapturedAt: time.Now().UTC()}
	if t != nil {
		t.mu.Lock()
		var candidates []*tracedCall
		for _, c := range t.calls {
			if !c.claimed && c.key == tool+":"+a.InputDigest {
				candidates = append(candidates, c)
			}
		}
		if len(candidates) == 1 && !candidates[0].ambiguous {
			candidates[0].claimed = true
			a = candidates[0].audit
		} else {
			a.RunID, a.UserMessage, a.UserTruncated = t.runID, t.user, t.userCut
			if len(candidates) > 0 {
				a.Correlation = "ambiguous"
				for _, c := range candidates {
					c.ambiguous = true
				}
			}
		}
		t.mu.Unlock()
	}
	return context.WithValue(ctx, callKey{}, a)
}

func (t *Trace) bind(id string, f completion) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if c := t.calls[id]; c != nil {
		c.complete = append(c.complete, f)
	}
}

func (t *Trace) Complete(id, output string, isError bool) {
	t.mu.Lock()
	c := t.calls[id]
	var callbacks []completion
	if c != nil {
		callbacks = append(callbacks, c.complete...)
	}
	if c != nil {
		c.streamDone = true
	}
	executorOwned := c != nil && c.executorOwned
	t.mu.Unlock()
	if executorOwned && !(isError && output == "tool execution interrupted") {
		return
	}
	if len(callbacks) == 0 {
		return
	}
	status := "succeeded"
	if isError {
		status = "failed"
		// The SDK synthesizes this when cancellation stops waiting for a tool;
		// it is not evidence that the underlying operation actually failed.
		if output == "tool execution interrupted" {
			status = "unknown"
		}
	}
	out, cut := bounded(output, outputLimit)
	for _, complete := range callbacks {
		complete(status, out, cut)
	}
}

// Finish marks missing results unknown, never successful. The tool may have
// been interrupted or its final event lost; this is distinct from a tool error.
func (t *Trace) Finish() {
	t.mu.Lock()
	var callbacks []completion
	for _, c := range t.calls {
		if !c.streamDone {
			callbacks = append(callbacks, c.complete...)
			c.streamDone = true
		}
	}
	t.mu.Unlock()
	for _, complete := range callbacks {
		complete("unknown", "执行结束但未收到工具结果", false)
	}
}

func auditFor(ctx context.Context, dec Decision, input []byte, status string) *db.InterceptAudit {
	a, ok := ctx.Value(callKey{}).(db.InterceptAudit)
	if !ok {
		a = db.InterceptAudit{Correlation: "unavailable", InputDigest: digestInput(input), CapturedAt: time.Now().UTC()}
	}
	a.InitialAction, a.InitialReason = dec.Action, dec.Message
	a.IntentID, _ = ctx.Value(intentKey{}).(int64)
	_, a.Worker = taskInfoFromCtx(ctx)
	a.SessionID = transcript.SessionIDFrom(ctx)
	if t, _ := ctx.Value(traceKey{}).(*Trace); t != nil && t.store != nil && a.SessionID != "" {
		if info, err := os.Stat(t.store.MainPath(a.SessionID)); err == nil {
			offset := info.Size()
			a.TranscriptOffset = &offset
		}
	}
	a.ModelFallback = dec.ModelFallback
	a.ModelInput, a.ModelInputDigest = dec.ModelInput, dec.ModelInputDigest
	a.RuleName, a.ConfigDigest, a.ProfileID = dec.RuleName, dec.ConfigDigest, dec.ProfileID
	a.ExecutionStatus = "not_started"
	if status == "allowed" {
		a.EffectiveAction, a.ExecutionStatus = "allow", "awaiting_result"
		if a.Correlation != "exact" {
			a.ExecutionStatus = "unknown"
		}
		// Keep the exact model input for EVERY model verdict, including automatic
		// allows. Raw audit history is not model input. Preserve the existing
		// lightweight allow-retention policy; render the saved input directly.
		a.UserMessage, a.UserTruncated = "", false
		a.Context, a.ContextTruncated = nil, false
	}
	if status == "denied" {
		a.EffectiveAction, a.ExecutionStatus = "deny", "not_executed"
	}
	return &a
}

func (i *Interceptor) bindResult(ctx context.Context, id int64, audit *db.InterceptAudit, toolName string) {
	t, _ := ctx.Value(traceKey{}).(*Trace)
	if t == nil || audit.Correlation != "exact" || audit.ToolUseID == "" {
		return
	}
	t.bind(audit.ToolUseID, func(status, output string, cut bool) {
		if err := i.db.CompleteIntercept(id, audit.RunID, audit.ToolUseID, status, output, cut); err != nil {
			log.Printf("[intercept] execution result update failed (approval=%d, tool_use_id=%s): %v", id, audit.ToolUseID, err)
		}
	})
	t.bindExecution(i.db, id, *audit, toolName)
}

func digestInput(input []byte) string {
	var value any
	d := json.NewDecoder(bytes.NewReader(input))
	d.UseNumber()
	if d.Decode(&value) == nil {
		if canonical, err := json.Marshal(value); err == nil {
			input = canonical
		}
	}
	h := sha256.Sum256(input)
	return hex.EncodeToString(h[:])
}

func bounded(s string, limit int) (string, bool) {
	if len(s) <= limit {
		return s, false
	}
	end := limit
	for end > 0 && !utf8.RuneStart(s[end]) {
		end--
	}
	return s[:end], true
}

// RunIDFrom identifies the host-owned prompt trace for evidence attribution.
func RunIDFrom(ctx context.Context) string {
	if t, _ := ctx.Value(traceKey{}).(*Trace); t != nil {
		return t.runID
	}
	return ""
}
