// Package llmpool implements LLM failover ("轮询"): a Provider decorator that
// walks an ordered chain of LLM profiles and moves to the next one when the
// current one can't serve the request — out of credit, revoked key, rate-limited
// past the SDK's own retries, or down.
//
// The chain is built by the server from llm_profiles (active profile first, then
// by priority), so the whole process shares ONE chain and ONE circuit-breaker
// registry: when a task discovers a profile is out of credit, every other task
// skips it immediately.
package llmpool

import (
	"sync"
	"time"
)

// backoff is the cooling-off ladder, indexed by trip count: the 1st trip cools
// for a minute, the 2nd for five, everything after that for half an hour. A
// profile that is merely rate-limited recovers quickly; one that keeps failing
// stops being probed every round.
var backoff = []time.Duration{time.Minute, 5 * time.Minute, 30 * time.Minute}

// State is one profile's circuit-breaker state.
type State struct {
	Fails     int       // consecutive failures; reset by a success
	Trips     int       // total trips, indexes the backoff ladder
	OpenUntil time.Time // zero / past = closed (usable)
	LastError string
	LastAt    time.Time
}

// Open reports whether the breaker is currently open (profile should be skipped).
func (s State) Open() bool { return time.Now().Before(s.OpenUntil) }

// softTripAfter is the DEFAULT number of consecutive TRANSIENT failures (429 /
// 5xx / network) that trip the breaker. Deterministic failures (no credit, bad
// key) trip on the first regardless. Overridable via Registry.SetPolicy.
const softTripAfter = 3

// SlotKey identifies either a whole channel (Model == "") or a specific model
// slot inside that channel (Model != "").
type SlotKey struct {
	ProfileID int64
	Model     string
}

// Registry holds the two-level circuit-breaker state of every channel and model
// slot. It is process-wide and outlives any single Pool instance, so rebuilding
// the pool never clears what we've learned about broken backends.
type Registry struct {
	mu      sync.Mutex
	m       map[SlotKey]*State
	probing map[SlotKey]bool

	// persist / forget mirror legacy channel-level state to the DB; persistSlot /
	// forgetSlot mirror two-level (profile_id, model) state.
	persist     func(id int64, st State)
	forget      func(id int64)
	persistSlot func(key SlotKey, st State)
	forgetSlot  func(key SlotKey)

	softTrip int
	cooldown time.Duration
}

// SetPolicy overrides the breaker's two knobs. softTrip: how many consecutive
// transient failures trip it (0 = default softTripAfter; negative = transient
// failures never trip it, leaving only the deterministic ones). cooldown: a fixed
// cooling-off window (0 = the 1min/5min/30min ladder). Safe to call at any time.
func (r *Registry) SetPolicy(softTrip int, cooldown time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.softTrip, r.cooldown = softTrip, cooldown
}

// SetSlotPersistence installs optional persistence callbacks for (profile_id, model) slots.
func (r *Registry) SetSlotPersistence(persist func(SlotKey, State), forget func(SlotKey)) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.persistSlot, r.forgetSlot = persist, forget
}

// tripAfter is the effective consecutive-transient-failure threshold. Callers
// hold r.mu. A negative override yields 0, which Trip reads as "never soft-trip".
func (r *Registry) tripAfter() int {
	if r.softTrip == 0 {
		return softTripAfter
	}
	return max(r.softTrip, 0)
}

// coolFor is the cooling-off window for the trips-th trip (1-based): the fixed
// override when set, else the ladder (last rung repeats). Callers hold r.mu.
func (r *Registry) coolFor(trips int) time.Duration {
	if r.cooldown > 0 {
		return r.cooldown
	}
	if trips-1 < len(backoff) {
		return backoff[trips-1]
	}
	return backoff[len(backoff)-1]
}

// NewRegistry builds an empty registry. persist/forget may be nil.
func NewRegistry(persist func(id int64, st State), forget func(id int64)) *Registry {
	return &Registry{
		m:       map[SlotKey]*State{},
		probing: map[SlotKey]bool{},
		persist: persist,
		forget:  forget,
	}
}

// Restore seeds channel-level state loaded from the DB at startup (bypasses persistence).
func (r *Registry) Restore(id int64, st State) {
	r.RestoreSlot(SlotKey{ProfileID: id}, st)
}

// RestoreSlot seeds slot-level state loaded from the DB at startup.
func (r *Registry) RestoreSlot(key SlotKey, st State) {
	r.mu.Lock()
	defer r.mu.Unlock()
	cp := st
	r.m[key] = &cp
}

// Get returns a copy of one profile's channel-level state.
func (r *Registry) Get(id int64) State {
	return r.GetSlot(SlotKey{ProfileID: id})
}

// GetSlot returns a copy of one slot's state.
func (r *Registry) GetSlot(key SlotKey) State {
	r.mu.Lock()
	defer r.mu.Unlock()
	if st := r.m[key]; st != nil {
		return *st
	}
	return State{}
}

// IsOpen reports whether a profile's channel-level breaker is in its cooling-off window.
func (r *Registry) IsOpen(id int64) bool { return r.Get(id).Open() }

// IsSlotOpen reports whether either the whole channel (id, "") OR the specific
// model slot (id, model) is currently in its cooling-off window.
func (r *Registry) IsSlotOpen(id int64, model string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if st := r.m[SlotKey{ProfileID: id}]; st != nil && st.Open() {
		return true
	}
	if model != "" {
		if st := r.m[SlotKey{ProfileID: id, Model: model}]; st != nil && st.Open() {
			return true
		}
	}
	return false
}

// TryAcquireProbe enforces single-flight half-open probing: when a slot or channel
// had previously tripped (Trips > 0) and its cooldown window just expired, only ONE
// concurrent request may probe it; sibling workers skip to healthy candidates until
// the probe either calls PassSlot or TripSlot. Healthy slots (Trips == 0) always pass.
func (r *Registry) TryAcquireProbe(id int64, model string) (allowed bool, release func()) {
	r.mu.Lock()
	defer r.mu.Unlock()
	chKey := SlotKey{ProfileID: id}
	slotKey := SlotKey{ProfileID: id, Model: model}
	var needsProbe []SlotKey
	if st := r.m[chKey]; st != nil {
		if st.Open() {
			return false, func() {}
		}
		if st.Trips > 0 {
			if r.probing[chKey] {
				return false, func() {}
			}
			needsProbe = append(needsProbe, chKey)
		}
	}
	if model != "" {
		if st := r.m[slotKey]; st != nil {
			if st.Open() {
				return false, func() {}
			}
			if st.Trips > 0 {
				if r.probing[slotKey] {
					return false, func() {}
				}
				needsProbe = append(needsProbe, slotKey)
			}
		}
	}
	if len(needsProbe) == 0 {
		return true, func() {}
	}
	for _, k := range needsProbe {
		r.probing[k] = true
	}
	var once sync.Once
	return true, func() {
		once.Do(func() {
			r.mu.Lock()
			for _, k := range needsProbe {
				delete(r.probing, k)
			}
			r.mu.Unlock()
		})
	}
}

// Pass records a successful channel-level call.
func (r *Registry) Pass(id int64) {
	r.PassSlot(id, "")
}

// PassSlot records a successful call on (id, model), clearing both any expired
// channel-level half-open state and this model slot's failure counters.
func (r *Registry) PassSlot(id int64, model string) {
	keys := []SlotKey{{ProfileID: id}}
	if model != "" {
		keys = append(keys, SlotKey{ProfileID: id, Model: model})
	}
	var forgotChannel bool
	var forgotSlots []SlotKey
	r.mu.Lock()
	for _, k := range keys {
		st := r.m[k]
		if st == nil || (st.Fails == 0 && st.Trips == 0 && st.OpenUntil.IsZero()) {
			continue
		}
		delete(r.m, k)
		delete(r.probing, k)
		forgotSlots = append(forgotSlots, k)
		if k.Model == "" {
			forgotChannel = true
		}
	}
	forget := r.forget
	forgetSlot := r.forgetSlot
	r.mu.Unlock()
	if forgotChannel && forget != nil {
		forget(id)
	}
	if forgetSlot != nil {
		for _, k := range forgotSlots {
			forgetSlot(k)
		}
	}
}

// Trip records a failed channel-level call.
func (r *Registry) Trip(id int64, errMsg string, hard bool) (tripped bool) {
	return r.TripSlot(id, "", errMsg, hard)
}

// TripSlot records a failed call against (id, model). Use model="" for channel-wide
// failures (401/402/403/shared account quota) and model="<name>" for model-specific
// failures (404/model_not_found/429/5xx/timeout).
func (r *Registry) TripSlot(id int64, model, errMsg string, hard bool, retryAt ...time.Time) (tripped bool) {
	key := SlotKey{ProfileID: id, Model: model}
	r.mu.Lock()
	st := r.m[key]
	if st == nil {
		st = &State{}
		r.m[key] = st
	}
	st.Fails++
	st.LastError = errMsg
	st.LastAt = time.Now()
	softTrip := r.tripAfter()
	if hard || (softTrip > 0 && st.Fails >= softTrip) {
		st.Trips++
		st.OpenUntil = time.Now().Add(r.coolFor(st.Trips))
		st.Fails = 0
		tripped = true
	}
	if len(retryAt) > 0 && retryAt[0].After(st.OpenUntil) && retryAt[0].After(time.Now()) {
		if !tripped {
			st.Trips++
		}
		st.OpenUntil = retryAt[0]
		st.Fails = 0
		tripped = true
	}
	snap := *st
	persist := r.persist
	persistSlot := r.persistSlot
	r.mu.Unlock()
	if model == "" && persist != nil {
		persist(id, snap)
	}
	if persistSlot != nil {
		persistSlot(key, snap)
	}
	return tripped
}

// Reset clears one profile's channel state AND all its model slots.
func (r *Registry) Reset(id int64) {
	r.ResetSlot(id, "*")
}

// ResetSlot clears either a single model slot or (when model == "*" or "") the
// entire profile's channel + slot breaker states.
func (r *Registry) ResetSlot(id int64, model string) {
	r.mu.Lock()
	if model == "*" || model == "" {
		for k := range r.m {
			if k.ProfileID == id && (model == "*" || k.Model == "") {
				delete(r.m, k)
				delete(r.probing, k)
			}
		}
	} else {
		k := SlotKey{ProfileID: id, Model: model}
		delete(r.m, k)
		delete(r.probing, k)
	}
	forget := r.forget
	forgetSlot := r.forgetSlot
	r.mu.Unlock()
	if (model == "*" || model == "") && forget != nil {
		forget(id)
	}
	if forgetSlot != nil {
		forgetSlot(SlotKey{ProfileID: id, Model: model})
	}
}

// Snapshot returns a copy of channel-level state keyed by profile id, preserving
// full compatibility with existing callers.
func (r *Registry) Snapshot() map[int64]State {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make(map[int64]State)
	for k, st := range r.m {
		if k.Model == "" {
			out[k.ProfileID] = *st
		}
	}
	return out
}

// SlotSnapshot returns a copy of all tracked channel + model-slot states.
func (r *Registry) SlotSnapshot() map[SlotKey]State {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make(map[SlotKey]State, len(r.m))
	for k, st := range r.m {
		out[k] = *st
	}
	return out
}
