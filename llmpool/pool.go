package llmpool

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"log"
	"regexp"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/Autumn-27/norma/llm"
)

// Member is one LLM profile in the chain, already built into a provider (wrapped
// with the recorder by the caller, so a failed attempt is still recorded under
// its own profile name).
type Member struct {
	ID       int64  // llm_profiles.id
	Name     string // profile name, for logs / UI
	Model    string
	Format   string // "anthropic" | "openai"
	Priority int    // the profile's configured priority (display only)
	Active   bool   // is_default (display only)
	// Rank is the ordering key the caller assigned: higher goes first, and members
	// sharing a Rank take turns leading (load-spreading across duplicate keys).
	// The caller encodes "active profile heads the chain" as a Rank above every
	// user-settable priority, so this type needs no policy of its own.
	Rank int
	// WindowTokens is the profile's context window in tokens. A member whose
	// window can't hold the request is skipped rather than made to fail on it.
	WindowTokens          int
	OmitThoughtSignatures bool
	Prov                  llm.Provider
}

// RankActive is the Rank the caller gives the chain head (the active profile, or
// an explicitly bound one) so it always outranks any configured priority.
const RankActive = int(^uint(0)>>1) - 1

// ErrExhausted is returned when every member of the chain failed.
var ErrExhausted = errors.New("LLM 轮询：所有配置均不可用")

type CoolingError struct{ RetryAt time.Time }

func (e *CoolingError) Error() string {
	return fmt.Sprintf("LLM 候选冷却中，最早重试时间 %s", e.RetryAt.Format(time.RFC3339))
}
func (e *CoolingError) Unwrap() error { return ErrExhausted }

func (p *Pool) unavailableError() error {
	var earliest time.Time
	for _, member := range p.members {
		channel := p.health.Get(member.ID).OpenUntil
		slot := p.health.GetSlot(SlotKey{ProfileID: member.ID, Model: member.Model}).OpenUntil
		if slot.After(channel) {
			channel = slot
		}
		if time.Now().Before(channel) && (earliest.IsZero() || channel.Before(earliest)) {
			earliest = channel
		}
	}
	if !earliest.IsZero() {
		return &CoolingError{RetryAt: earliest}
	}
	// All eligible candidates may be owned by concurrent half-open probes.
	// This is a temporary wait, not a configuration failure.
	return &CoolingError{RetryAt: time.Now().Add(2 * time.Second)}
}

// Pool is an llm.Provider that fails over across an ordered chain of members.
// It is safe for concurrent use: members are immutable after construction and
// all mutable state lives in the shared Registry.
type Pool struct {
	members []*Member // in chain order (active first, then priority DESC)
	health  *Registry
	rr      atomic.Uint64 // rotates the starting point within an equal-priority group
}

// New builds a Pool over members (already in chain order). Returns nil when the
// chain is empty. A single-member chain is still a valid Pool — it just behaves
// exactly like the bare provider.
func New(members []*Member, health *Registry) *Pool {
	if len(members) == 0 {
		return nil
	}
	if health == nil {
		health = NewRegistry(nil, nil)
	}
	return &Pool{members: members, health: health}
}

// Members returns the chain in order (read-only).
func (p *Pool) Members() []*Member { return p.members }

// Head returns the first member of the chain.
func (p *Pool) Head() *Member { return p.members[0] }

// Stream implements llm.Provider with failover.
//
// The one hard rule: a member may only be abandoned BEFORE it has yielded any
// event. Once text or a tool_use has reached the caller, re-sending the same
// request to another model would duplicate output and corrupt the conversation
// history — so a mid-stream failure is surfaced as-is and left to the agent
// harness's resume logic. Fortunately the failures this exists for (402 no
// credit, 401 bad key, 429, 5xx) all surface during request establishment,
// before the body is read, so they always land in the safe window.
func (p *Pool) Stream(ctx context.Context, req llm.CompletionRequest) iter.Seq2[llm.StreamEvent, error] {
	order, allFallback := p.order(req)
	return func(yield func(llm.StreamEvent, error) bool) {
		var lastErr error
		deadChannels := map[int64]bool{}
		var prev *Member
		tried := 0
		for i, m := range order {
			if deadChannels[m.ID] {
				continue
			}
			var releaseProbe func() = func() {}
			if !allFallback {
				ok, rel := p.health.TryAcquireProbe(m.ID, m.Model)
				if !ok {
					continue
				}
				releaseProbe = rel
			}
			tried++
			callReq := sanitizeRequestForMember(req, prev, m)
			prev = m
			emitted := false
			var prelude []llm.StreamEvent
			var failed error
			for ev, err := range m.Prov.Stream(ctx, callReq) {
				if err != nil && !emitted {
					dec := classifyFailure(ctx, err)
					if dec.Failover {
						failed = err
						break // safe window: nothing reached the caller yet
					}
				}
				if err == nil && !emitted {
					if !ev.CommitsOutput() {
						prelude = append(prelude, ev)
						continue
					}
					for _, buffered := range prelude {
						if !yield(buffered, nil) {
							releaseProbe()
							return
						}
					}
					prelude = nil
					emitted = true
				}
				if err != nil && emitted {
					// Preserve the partial response, but retain the provider fault
					// for the next request's health decision.
					dec := classifyFailure(ctx, err)
					if dec.Failover {
						model := m.Model
						if dec.ChannelScope {
							model = ""
						}
						p.health.TripSlot(m.ID, model, trimErr(err), dec.Hard, dec.RetryAt)
					}
				}
				if !yield(ev, err) {
					releaseProbe()
					return // caller stopped consuming (cancel / early exit)
				}
				if err != nil {
					releaseProbe()
					return // terminal error already handed to the caller
				}
			}
			if failed == nil {
				p.health.PassSlot(m.ID, m.Model)
				releaseProbe()
				return
			}
			releaseProbe()
			lastErr = failed
			dec := classifyFailure(ctx, failed)
			if dec.ChannelScope {
				deadChannels[m.ID] = true
				if p.health.TripSlot(m.ID, "", trimErr(failed), dec.Hard, dec.RetryAt) {
					log.Printf("[llmpool] 渠道 %q 已整体熔断：%s", m.Name, trimErr(failed))
				}
			} else {
				if p.health.TripSlot(m.ID, m.Model, trimErr(failed), dec.Hard, dec.RetryAt) {
					log.Printf("[llmpool] 模型槽位 %q(%s) 已熔断：%s", m.Name, m.Model, trimErr(failed))
				}
			}
			if next := nextEligibleMember(order[i+1:], deadChannels); next != nil {
				log.Printf("[llmpool] LLM 故障转移：%q(%s) → %q(%s)，原因：%s",
					m.Name, m.Model, next.Name, next.Model, trimErr(failed))
			}
		}
		if lastErr == nil {
			lastErr = p.unavailableError()
		}
		log.Printf("[llmpool] 轮询链已耗尽(尝试 %d/%d 个候选均失败)，最后错误：%s", tried, len(order), trimErr(lastErr))
		yield(llm.StreamEvent{}, fmt.Errorf("%w：%w", ErrExhausted, lastErr))
	}
}

// Complete implements llm.Provider with failover for non-streaming calls. A
// non-streaming request is atomic — it never delivers partial output — so every
// failover-eligible failure lands in the safe window and the next member can be
// tried without risk of duplicated output. Mirrors Stream's health-tripping and
// chain-exhaustion behavior.
func (p *Pool) Complete(ctx context.Context, req llm.CompletionRequest) (llm.Message, string, llm.Usage, error) {
	order, allFallback := p.order(req)
	var lastErr error
	deadChannels := map[int64]bool{}
	var prev *Member
	tried := 0
	for i, m := range order {
		if deadChannels[m.ID] {
			continue
		}
		var releaseProbe func() = func() {}
		if !allFallback {
			ok, rel := p.health.TryAcquireProbe(m.ID, m.Model)
			if !ok {
				continue
			}
			releaseProbe = rel
		}
		tried++
		callReq := sanitizeRequestForMember(req, prev, m)
		prev = m
		msg, sr, usage, err := m.Prov.Complete(ctx, callReq)
		if err == nil {
			p.health.PassSlot(m.ID, m.Model)
			releaseProbe()
			return msg, sr, usage, nil
		}
		releaseProbe()
		dec := classifyFailure(ctx, err)
		if !dec.Failover {
			p.health.PassSlot(m.ID, m.Model)
			return llm.Message{}, "", llm.Usage{}, err
		}
		lastErr = err
		if dec.ChannelScope {
			deadChannels[m.ID] = true
			if p.health.TripSlot(m.ID, "", trimErr(err), dec.Hard, dec.RetryAt) {
				log.Printf("[llmpool] 渠道 %q 已整体熔断：%s", m.Name, trimErr(err))
			}
		} else {
			if p.health.TripSlot(m.ID, m.Model, trimErr(err), dec.Hard, dec.RetryAt) {
				log.Printf("[llmpool] 模型槽位 %q(%s) 已熔断：%s", m.Name, m.Model, trimErr(err))
			}
		}
		if next := nextEligibleMember(order[i+1:], deadChannels); next != nil {
			log.Printf("[llmpool] LLM 故障转移：%q(%s) → %q(%s)，原因：%s",
				m.Name, m.Model, next.Name, next.Model, trimErr(err))
		}
	}
	if lastErr == nil {
		lastErr = p.unavailableError()
	}
	log.Printf("[llmpool] 轮询链已耗尽(尝试 %d/%d 个候选均失败)，最后错误：%s", tried, len(order), trimErr(lastErr))
	return llm.Message{}, "", llm.Usage{}, fmt.Errorf("%w：%w", ErrExhausted, lastErr)
}

func nextEligibleMember(rem []*Member, deadChannels map[int64]bool) *Member {
	for _, m := range rem {
		if !deadChannels[m.ID] {
			return m
		}
	}
	return nil
}

// order picks the members to try, in order: skip those in a cooling-off window
// and those whose context window can't hold this request, then rotate within each
// equal-priority group so same-priority profiles share the load. Never returns an
// empty slice when candidates are available. If all candidates are cooling or
// incompatible, return no candidates; callers must respect the shared breaker.
func (p *Pool) order(req llm.CompletionRequest) (candidates []*Member, fallbackAllTripped bool) {
	est := estimateTokens(req)
	var open []*Member
	var healthyOversized []*Member
	maxWindow := 0
	for _, m := range p.members {
		if p.health.IsSlotOpen(m.ID, m.Model) {
			continue
		}
		if m.WindowTokens > 0 && est > m.WindowTokens {
			healthyOversized = append(healthyOversized, m)
			if m.WindowTokens > maxWindow {
				maxWindow = m.WindowTokens
			}
			continue // would 400 on length — not a useful failover target when larger windows exist
		}
		open = append(open, m)
	}
	if len(open) == 0 {
		// Never hit a cooling member; however, if healthy non-cooling members were
		// skipped solely by the crude byte-length heuristic (len*2/7), try the
		// largest-window healthy member(s) rather than misreporting CoolingError.
		if len(healthyOversized) > 0 {
			for _, m := range healthyOversized {
				if m.WindowTokens == maxWindow {
					open = append(open, m)
				}
			}
			return rotateGroups(open, p.rr.Add(1)-1), false
		}
		return nil, false
	}
	return rotateGroups(open, p.rr.Add(1)-1), false
}

// rotateGroups rotates each run of equal-ranked members by n, so profiles sharing
// a priority take turns going first (free load-spreading across duplicate keys).
// The chain head has its own Rank and always stays at the front.
func rotateGroups(in []*Member, n uint64) []*Member {
	out := make([]*Member, 0, len(in))
	for i := 0; i < len(in); {
		j := i + 1
		for j < len(in) && in[j].Rank == in[i].Rank {
			j++
		}
		g := in[i:j]
		if len(g) > 1 {
			off := int(n % uint64(len(g)))
			for k := range g {
				out = append(out, g[(k+off)%len(g)])
			}
		} else {
			out = append(out, g...)
		}
		i = j
	}
	return out
}

// statusRe pulls the HTTP status out of the SDK's error text, which is formatted
// as "<prefix>: status <code>: <body>" (norma/llm/retry.go). The SDK exposes no
// typed error, so the string is what we have.
var statusRe = regexp.MustCompile(`status (\d{3})`)

// statusOf returns the HTTP status carried by err, or 0 if it isn't one.
func statusOf(err error) int {
	var status *llm.HTTPStatusError
	if errors.As(err, &status) {
		return status.Status
	}
	m := statusRe.FindStringSubmatch(err.Error())
	if m == nil {
		return 0
	}
	code, _ := strconv.Atoi(m[1])
	return code
}

// FailureDecision classifies how the router should react to an error from a member.
type FailureDecision struct {
	RetryAt      time.Time
	Failover     bool
	ChannelScope bool // true = isolate entire channel (401/402/403/account quota); false = isolate only (ID, Model)
	Hard         bool // true = deterministic failure, trip immediately on 1st failure
}

var channelQuotaMarkers = []string{
	"insufficient_quota", "quota_exceeded", "quota exhausted",
	"exceeded your current quota", "billing_hard_limit_reached",
	"billing hard limit", "billing_not_active", "credit balance", "insufficient credit",
	"insufficient balance", "balance is too low", "payment required",
	"余额不足", "额度不足", "额度已用尽", "欠费",
}

var gatewayModelUnavailableMarkers = []string{
	"model_not_found", "does not exist", "unsupported model", "model_not_supported",
	"unknown model", "decommissioned", "no available channel", "no availabledistributor",
	"无可用渠道", "当前分组", "未配置该模型", "distributor", "not supported for this model",
}

func isChannelQuotaExhausted(msg string) bool {
	low := strings.ToLower(msg)
	if strings.Contains(low, "rate limit") || strings.Contains(low, "rate_limit") || strings.Contains(low, "too many requests") || strings.Contains(low, "rpm") || strings.Contains(low, "tpm") {
		return false
	}
	for _, m := range channelQuotaMarkers {
		if strings.Contains(low, m) {
			return true
		}
	}
	return false
}

func isGatewayModelUnavailable(msg string) bool {
	low := strings.ToLower(msg)
	for _, m := range gatewayModelUnavailableMarkers {
		if strings.Contains(low, m) {
			return true
		}
	}
	return false
}

func classifyFailure(ctx context.Context, err error) (decision FailureDecision) {
	defer func() {
		var status *llm.HTTPStatusError
		if decision.Failover && errors.As(err, &status) {
			decision.RetryAt = status.RetryAt
			if failureScopeIs(status.Body, "channel") {
				decision.ChannelScope = true
			}
		}
	}()
	if err == nil {
		return FailureDecision{}
	}
	// A transport's own deadline can expire while the caller still has time
	// to use another model. Only the caller's deadline cancels the whole chain.
	if ctx.Err() != nil || errors.Is(err, context.Canceled) || llm.IsLocalRequestError(err) {
		return FailureDecision{}
	}
	msg := err.Error()
	code := statusOf(err)
	// Gateways can reject credentials for one model while the channel remains
	// usable. Prefer explicit structured scope over the coarse HTTP status.
	var status *llm.HTTPStatusError
	if errors.As(err, &status) && failureScopeIs(status.Body, "model") {
		return FailureDecision{Failover: true, Hard: code == 401 || code == 403 || code == 404}
	}
	switch {
	case code == 401 || code == 402 || code == 403:
		return FailureDecision{Failover: true, ChannelScope: true, Hard: true}
	case isChannelQuotaExhausted(msg):
		return FailureDecision{Failover: true, ChannelScope: true, Hard: true}
	case code == 404:
		return FailureDecision{Failover: true, ChannelScope: false, Hard: true}
	case (code == 400 || code == 422) && isGatewayModelUnavailable(msg):
		return FailureDecision{Failover: true, ChannelScope: false, Hard: true}
	case code == 400 || code == 413 || code == 422:
		return FailureDecision{Failover: false}
	case code == 0 || code == 408 || code == 429 || code >= 500:
		return FailureDecision{Failover: true, ChannelScope: false, Hard: false}
	}
	return FailureDecision{}
}

func failureScopeIs(body, expected string) bool {
	var value any
	if json.Unmarshal([]byte(body), &value) != nil {
		return false
	}
	var visit func(any) bool
	visit = func(value any) bool {
		object, ok := value.(map[string]any)
		if !ok {
			return false
		}
		for key, item := range object {
			normalized := strings.ToLower(strings.ReplaceAll(key, "_", ""))
			if normalized == "credentialscope" || normalized == "errorscope" || normalized == "scope" {
				if scope, ok := item.(string); ok && strings.EqualFold(scope, expected) {
					return true
				}
			}
			if visit(item) {
				return true
			}
		}
		return false
	}
	return visit(value)
}

// sanitizeRequestForMember strips vendor-specific thought signatures or incompatible
// reasoning signatures when failing over across different models or wire formats so
// Model B never rejects Model A's proprietary signature with HTTP 400.
func sanitizeRequestForMember(req llm.CompletionRequest, prev, next *Member) llm.CompletionRequest {
	if next == nil || (prev == nil && !next.OmitThoughtSignatures) {
		return req
	}
	crossFormat := prev != nil && prev.Format != "" && next.Format != "" && prev.Format != next.Format
	crossModel := prev != nil && prev.Model != next.Model
	if !crossFormat && !crossModel && !next.OmitThoughtSignatures {
		return req
	}
	cloned := make([]llm.Message, len(req.Messages))
	changed := false
	for i, m := range req.Messages {
		blocks := make([]llm.ContentBlock, 0, len(m.Content))
		msgChanged := false
		for _, b := range m.Content {
			if b.ThoughtSignature != "" && (crossFormat || crossModel || next.OmitThoughtSignatures) {
				b.ThoughtSignature = ""
				msgChanged = true
			}
			if b.Type == llm.BlockThinking && crossFormat && b.Signature != "" {
				b.Signature = ""
				msgChanged = true
			}
			blocks = append(blocks, b)
		}
		if msgChanged {
			m.Content = blocks
			changed = true
		}
		cloned[i] = m
	}
	if !changed {
		return req
	}
	req.Messages = cloned
	return req
}

// shouldFailover reports whether err justifies trying the next member.
func shouldFailover(ctx context.Context, err error) bool {
	return classifyFailure(ctx, err).Failover
}

// isHardFailure reports whether the failure is deterministic rather than transient.
func isHardFailure(err error) bool {
	return classifyFailure(context.Background(), err).Hard
}

// trimErr shortens an error for logs/UI — provider bodies can be long.
func trimErr(err error) string {
	s := strings.TrimSpace(strings.ReplaceAll(err.Error(), "\n", " "))
	if len(s) > 300 {
		s = s[:300] + "…"
	}
	return s
}

// estimateTokens roughly sizes a request so members whose context window clearly
// can't hold it are skipped. Deliberately crude (~3.5 chars/token) and biased to
// over-estimate slightly; it only needs to tell "fits" from "nowhere near".
func estimateTokens(req llm.CompletionRequest) int {
	n := 0
	for _, s := range req.System {
		n += len(s)
	}
	for _, m := range req.Messages {
		n += blocksLen(m.Content)
	}
	for _, t := range req.Tools {
		// InputSchema is a decoded map, so its serialized size isn't available
		// cheaply — charge a flat ~120 chars per top-level property instead.
		n += len(t.Name) + len(t.Description) + len(t.InputSchema)*120
	}
	return n * 2 / 7 // ≈ len/3.5
}

func blocksLen(bs []llm.ContentBlock) int {
	n := 0
	for _, b := range bs {
		n += len(b.Text) + len(b.Thinking) + len(b.Input) + len(b.Name)
		if len(b.Content) > 0 {
			n += blocksLen(b.Content)
		}
	}
	return n
}
