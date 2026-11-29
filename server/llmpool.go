package server

import (
	"log"
	"time"

	"github.com/Alexander4731/Vestrail/agent"
	"github.com/Alexander4731/Vestrail/db"
	"github.com/Alexander4731/Vestrail/llmpool"
	"github.com/Autumn-27/norma/llm"
)

// LLM 轮询(故障转移)的服务端接线。设计见 docs/LLM轮询设计.md：
//   - 全局激活配置这条路径(agent 未绑定、任务未 pin)才轮询;
//   - 绑定/pin 的路径默认独占该配置,失败即失败(可由 llm_pool_bind_fallback 打开兜底);
//   - 链序 = 激活配置 → 其余按 priority DESC,排除 pool_exclude 的;
//   - 熔断状态进程级共享(s.llmHealth),重建 pool 不清空。

// newLLMHealthRegistry builds the process-wide circuit-breaker registry, mirroring
// state into PG so a cooling-off window survives a restart. Writes are async and
// best-effort — the in-memory copy is authoritative.
func newLLMHealthRegistry(pg *db.DB) *llmpool.Registry {
	if pg == nil {
		return llmpool.NewRegistry(nil, nil)
	}
	persist := func(id int64, st llmpool.State) {
		h := db.LLMHealth{ProfileID: id, Fails: st.Fails, Trips: st.Trips, LastError: st.LastError}
		if !st.OpenUntil.IsZero() {
			t := st.OpenUntil
			h.OpenUntil = &t
		}
		go func() {
			if err := pg.SaveLLMHealth(h); err != nil {
				log.Printf("[llmpool] 熔断状态落库失败: %v", err)
			}
		}()
	}
	forget := func(id int64) {
		go func() { _ = pg.ClearLLMHealth(id) }()
	}
	reg := llmpool.NewRegistry(persist, forget)
	reg.SetSlotPersistence(func(key llmpool.SlotKey, st llmpool.State) {
		h := db.LLMSlotHealth{
			ProfileID: key.ProfileID, Model: key.Model,
			Fails: st.Fails, Trips: st.Trips, LastError: st.LastError,
		}
		if !st.OpenUntil.IsZero() {
			t := st.OpenUntil
			h.OpenUntil = &t
		}
		go func() {
			if err := pg.SaveLLMSlotHealth(h); err != nil {
				log.Printf("[llmpool] 槽位熔断状态落库失败: %v", err)
			}
		}()
	}, func(key llmpool.SlotKey) {
		go func() { _ = pg.ClearLLMSlotHealth(key.ProfileID, key.Model) }()
	})
	// Restore only windows that haven't expired (LoadLLMHealth filters), so a
	// profile that finished cooling while we were down comes back healthy.
	if rows, err := pg.LoadLLMHealth(); err == nil {
		for _, h := range rows {
			st := llmpool.State{Fails: h.Fails, Trips: h.Trips, LastError: h.LastError, LastAt: h.LastAt}
			if h.OpenUntil != nil {
				st.OpenUntil = *h.OpenUntil
			}
			reg.Restore(h.ProfileID, st)
			log.Printf("[llmpool] 恢复熔断状态: 配置 #%d 冷却至 %s", h.ProfileID, st.OpenUntil.Format(time.RFC3339))
		}
	}
	if slotRows, err := pg.LoadLLMSlotHealth(); err == nil {
		for _, h := range slotRows {
			st := llmpool.State{Fails: h.Fails, Trips: h.Trips, LastError: h.LastError, LastAt: h.LastAt}
			if h.OpenUntil != nil {
				st.OpenUntil = *h.OpenUntil
			}
			reg.RestoreSlot(llmpool.SlotKey{ProfileID: h.ProfileID, Model: h.Model}, st)
		}
	}
	return reg
}

// poolMembers builds all enabled model-slot members for a profile, reusing the
// per-slot provider cache so every slot in the same channel shares one rate limiter.
func (s *Server) poolMembers(p *db.LLMProfile, baseRank int, roleKey string, fastFail bool) []*llmpool.Member {
	if p == nil {
		return nil
	}
	enabled := p.EnabledModels(roleKey)
	if len(enabled) == 0 {
		return nil
	}
	out := make([]*llmpool.Member, 0, len(enabled))
	for i := range enabled {
		slot := enabled[i]
		prov, cfg, ok := s.providerForProfileSlot(p, &slot, fastFail)
		if !ok {
			continue
		}
		// Keep intra-channel model order deterministic while preserving equal-rank
		// rotation across distinct duplicate-priority profiles when len(enabled)==1.
		rank := baseRank
		if baseRank == llmpool.RankActive {
			rank = llmpool.RankActive - i
		}
		out = append(out, &llmpool.Member{
			ID: p.ID, Name: p.Name, Model: cfg.Model, Format: p.Format,
			Priority: p.Priority, Active: p.IsDefault, Rank: rank,
			WindowTokens: cfg.CompactionWindow(), OmitThoughtSignatures: p.OmitThoughtSignatures,
			Prov: prov,
		})
	}
	return out
}

// poolChain reads the failover chain from the DB. Even when cross-profile LLMPoolEnabled
// is false, if headID itself has 2+ enabled models in its channel, an intra-channel
// Pool over those enabled models is returned so Model A -> Model B works out of the box.
func (s *Server) poolChain(headID int64, headProv llm.Provider, headCfg agent.Config) *llmpool.Pool {
	return s.poolChainForRole(headID, "", headProv, headCfg)
}

func (s *Server) poolChainForRole(headID int64, roleKey string, _ llm.Provider, _ agent.Config) *llmpool.Pool {
	if s.m == nil || s.m.pg == nil {
		return nil
	}
	crossProfile := s.m.LLMPoolEnabled()
	var profs []*db.LLMProfile
	if crossProfile {
		var err error
		profs, err = s.m.pg.PoolProfiles()
		if err != nil {
			log.Printf("[llmpool] 读取轮询链失败: %v", err)
			return nil
		}
	}
	var head *db.LLMProfile
	for _, p := range profs {
		if p.ID == headID {
			head = p
			break
		}
	}
	if head == nil {
		if p, err := s.m.pg.ProfileByID(headID); err == nil && p != nil {
			head = p
		} else {
			return nil
		}
	}
	totalCandidates := len(head.EnabledModels(roleKey))
	if crossProfile {
		for _, p := range profs {
			if p.ID != headID {
				totalCandidates += len(p.EnabledModels(roleKey))
			}
		}
	}
	if totalCandidates < 2 {
		return nil
	}
	members := s.poolMembers(head, llmpool.RankActive, roleKey, true)
	if crossProfile {
		for _, p := range profs {
			if p.ID == headID {
				continue
			}
			// Keep headroom below head's intra-channel slots (up to 64 models).
			rank := p.Priority
			if p.IsDefault {
				rank = llmpool.RankActive - 100
			}
			members = append(members, s.poolMembers(p, rank, roleKey, true)...)
		}
	}
	if len(members) < 2 {
		return nil
	}
	return llmpool.New(members, s.llmHealth)
}

// poolForActive wraps the globally-active provider in the failover chain. Returns
// prov unchanged when failover is off or there's nothing to fall back to.
func (s *Server) poolForActive(activeID int64, prov llm.Provider, cfg agent.Config) llm.Provider {
	pool := s.poolChain(activeID, prov, cfg)
	if pool == nil {
		return prov
	}
	names := make([]string, 0, len(pool.Members()))
	for _, m := range pool.Members() {
		names = append(names, m.Name+"/"+m.Model)
	}
	log.Printf("[llmpool] LLM 轮询已启用，链路(%d): %v", len(names), names)
	return pool
}

// poolForBinding wraps a BOUND profile's provider so it falls back to the chain.
// Only active when both the failover master switch and the bound-fallback switch
// are on; otherwise a bound profile stays exclusive (fails hard), which is the
// default and the documented precedence.
func (s *Server) poolForBinding(id int64, prov llm.Provider, cfg agent.Config) llm.Provider {
	if s.m == nil || !s.m.LLMPoolEnabled() || !s.m.LLMPoolBindFallback() {
		return prov
	}
	if pool := s.poolChain(id, prov, cfg); pool != nil {
		return pool
	}
	return prov
}

// LLMSlotStatus reports per-model slot health inside a channel profile.
type LLMSlotStatus struct {
	Model        string `json:"model"`
	Enabled      bool   `json:"enabled"`
	RoleTier     string `json:"role_tier,omitempty"`
	State        string `json:"state"` // "ok" | "degraded" | "tripped" | "disabled"
	Fails        int    `json:"fails"`
	Trips        int    `json:"trips"`
	CooldownSecs int    `json:"cooldown_secs"`
	LastError    string `json:"last_error,omitempty"`
	LastAt       string `json:"last_at,omitempty"`
}

// LLMPoolMemberStatus is one chain entry as shown in the UI.
type LLMPoolMemberStatus struct {
	ProfileID string `json:"profile_id"`
	Name      string `json:"name"`
	Model     string `json:"model"`
	Format    string `json:"format"`
	Priority  int    `json:"priority"`
	Active    bool   `json:"active"`   // is the globally-activated profile
	Excluded  bool   `json:"excluded"` // pool_exclude — not a failover target
	// Health: state is "ok" | "degraded" (failing but not tripped) | "tripped".
	State        string          `json:"state"`
	Fails        int             `json:"fails"`
	Trips        int             `json:"trips"`
	CooldownSecs int             `json:"cooldown_secs"` // remaining cooling-off seconds; 0 = none
	LastError    string          `json:"last_error,omitempty"`
	LastAt       string          `json:"last_at,omitempty"`
	Slots        []LLMSlotStatus `json:"slots,omitempty"`
}

// llmPoolStatus reports the whole picture for the LLM page: whether failover is
// on, the resolved chain order, and each profile + model slot's breaker state.
func (s *Server) llmPoolStatus() map[string]any {
	out := map[string]any{
		"enabled":       false,
		"bind_fallback": false,
		"chain":         []LLMPoolMemberStatus{},
	}
	if s.m == nil || s.m.pg == nil {
		return out
	}
	out["enabled"] = s.m.LLMPoolEnabled()
	out["bind_fallback"] = s.m.LLMPoolBindFallback()

	all, err := s.m.pg.ListProfiles()
	if err != nil {
		return out
	}
	slotHealth := s.llmHealth.SlotSnapshot()
	now := time.Now()
	chain := make([]LLMPoolMemberStatus, 0, len(all))
	for _, p := range all {
		st := slotHealth[llmpool.SlotKey{ProfileID: p.ID}]
		m := LLMPoolMemberStatus{
			ProfileID: i64s(p.ID), Name: p.Name, Model: p.Model, Format: p.Format,
			Priority: p.Priority, Active: p.IsDefault, Excluded: p.PoolExclude,
			State: "ok", Fails: st.Fails, Trips: st.Trips,
			LastError: st.LastError,
		}
		if st.Open() {
			m.State = "tripped"
			m.CooldownSecs = int(st.OpenUntil.Sub(now).Seconds()) + 1
		} else if st.Fails > 0 {
			m.State = "degraded"
		}
		if !st.LastAt.IsZero() {
			m.LastAt = st.LastAt.Format(time.RFC3339)
		}
		_, models := db.NormalizeChannelModels(p.Model, p.Models)
		for _, cm := range models {
			sst := slotHealth[llmpool.SlotKey{ProfileID: p.ID, Model: cm.Model}]
			ss := LLMSlotStatus{
				Model: cm.Model, Enabled: cm.Enabled, RoleTier: cm.RoleTier,
				State: "ok", Fails: sst.Fails, Trips: sst.Trips, LastError: sst.LastError,
			}
			if !cm.Enabled {
				ss.State = "disabled"
			} else if m.State == "tripped" {
				ss.State = "tripped"
				ss.CooldownSecs = m.CooldownSecs
			} else if sst.Open() {
				ss.State = "tripped"
				ss.CooldownSecs = int(sst.OpenUntil.Sub(now).Seconds()) + 1
			} else if sst.Fails > 0 {
				ss.State = "degraded"
			}
			if !sst.LastAt.IsZero() {
				ss.LastAt = sst.LastAt.Format(time.RFC3339)
			}
			m.Slots = append(m.Slots, ss)
		}
		chain = append(chain, m)
	}
	sortPoolStatus(chain)
	out["chain"] = chain
	return out
}

// sortPoolStatus orders the status rows exactly like the live chain: active first,
// then priority DESC, then id ASC (the incoming slice is already id-ordered, so a
// stable insertion sort on the first two keys is enough).
func sortPoolStatus(in []LLMPoolMemberStatus) {
	for i := 1; i < len(in); i++ {
		for j := i; j > 0 && poolLess(in[j], in[j-1]); j-- {
			in[j], in[j-1] = in[j-1], in[j]
		}
	}
}

func poolLess(a, b LLMPoolMemberStatus) bool {
	if a.Active != b.Active {
		return a.Active
	}
	return a.Priority > b.Priority
}
