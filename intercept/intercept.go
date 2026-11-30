// Package intercept implements the user-configurable tool-call interception layer.
// Rules are loaded from the database, cached in memory, and evaluated in priority
// order (highest first) on every PreToolUse event. Three actions are supported:
//
//   - allow: immediately permits the call, skipping lower-priority rules.
//   - deny:  blocks the call and returns a message to the model.
//   - ask:   blocks the call, creates an intercept_pending record, writes an
//     activity to the active conversation, then waits for the user to approve or
//     deny via the /api/intercept/pending/{id}/decide endpoint.
//
// The timeout behaviour is configurable at runtime via SetTimeoutConfig.
package intercept

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Alexander4731/Vestrail/db"
)

// ctxKey is the unexported context key type to avoid collisions.
type ctxKey int

// ConvIDKey stores the active conversation ID in a context.Context so the
// interceptor can associate "ask" pending records with the right conversation.
const ConvIDKey ctxKey = 0

// WithConvID returns a child context carrying convID.
func WithConvID(ctx context.Context, convID int64) context.Context {
	return context.WithValue(ctx, ConvIDKey, convID)
}

// ConvIDFromContext extracts the conversation ID (0 if absent).
func ConvIDFromContext(ctx context.Context) int64 {
	v, _ := ctx.Value(ConvIDKey).(int64)
	return v
}

// taskCtxKey is a separate unexported key type for task context values.
type taskCtxKey int

const (
	taskInfoCtxKey taskCtxKey = 1
	taskEmitCtxKey taskCtxKey = 2
)

type taskCtxInfo struct{ taskID, agentName string }

// WithTaskContext injects task metadata and an emit function into ctx so that
// HandleAsk can tag pending records and write intercept_request activities to
// the task's exploration stream (making them appear inline in session transcripts).
func WithTaskContext(ctx context.Context, taskID, agentName string, emit func(db.Activity)) context.Context {
	ctx = context.WithValue(ctx, taskInfoCtxKey, taskCtxInfo{taskID, agentName})
	if emit != nil {
		ctx = context.WithValue(ctx, taskEmitCtxKey, emit)
	}
	return ctx
}

func taskInfoFromCtx(ctx context.Context) (taskID, agentName string) {
	if v, ok := ctx.Value(taskInfoCtxKey).(taskCtxInfo); ok {
		return v.taskID, v.agentName
	}
	return "", ""
}

func taskEmitFromCtx(ctx context.Context) func(db.Activity) {
	f, _ := ctx.Value(taskEmitCtxKey).(func(db.Activity))
	return f
}

// compiledRule is an InterceptRule with the regex pre-compiled (nil for string rules).
type compiledRule struct {
	db.InterceptRule
	re *regexp.Regexp
}

// pendingManager tracks in-flight "ask" requests via per-request channels.
type pendingManager struct {
	mu sync.Mutex
	ch map[int64]chan bool
}

func newPendingManager() *pendingManager { return &pendingManager{ch: map[int64]chan bool{}} }

func (p *pendingManager) add(id int64) chan bool {
	ch := make(chan bool, 1)
	p.mu.Lock()
	p.ch[id] = ch
	p.mu.Unlock()
	return ch
}

func (p *pendingManager) resolve(id int64, allowed bool) {
	p.mu.Lock()
	ch, ok := p.ch[id]
	delete(p.ch, id)
	p.mu.Unlock()
	if ok {
		ch <- allowed
	}
}

func (p *pendingManager) remove(id int64) {
	p.mu.Lock()
	delete(p.ch, id)
	p.mu.Unlock()
}

// Reviewer runs the LLM fallback judge for one tool call and returns its verdict
// as a Decision (Action ∈ allow|ask|deny; empty Action means the reply could not
// be parsed). It is injected by the server layer so the intercept package stays
// free of any llm dependency. profileID == 0 means "use the active/default profile".
type Reviewer func(ctx context.Context, profileID int64, prompt string, input ReviewInput) (Decision, error)

// Interceptor loads intercept rules from the database and evaluates them on
// tool calls. It is safe for concurrent use.
type Interceptor struct {
	db                 *db.DB
	mu                 sync.RWMutex
	cached             []compiledRule          // sorted by priority DESC; nil means not loaded yet
	enabledTools       map[string]bool         // nil means not loaded yet
	assetBlockRules    []db.AssetInterceptRule // cached global asset block rules; nil means not loaded yet
	assetRulesReady    bool
	assetRulesRevision uint64
	pending            *pendingManager
	reviewer           Reviewer            // nil = LLM fallback judge not wired
	pendingObserver    func(PendingNotice) // optional callback on new pending approval
}

// SetReviewer installs the LLM fallback judge callback. Passing nil disables it.
func (i *Interceptor) SetReviewer(r Reviewer) {
	i.mu.Lock()
	i.reviewer = r
	i.mu.Unlock()
}

// SetPendingObserver installs an optional callback fired whenever HandleAsk
// persists a new pending high-risk approval (used to trigger real-time browser
// notifications without coupling intercept to server/notify).
func (i *Interceptor) SetPendingObserver(fn func(PendingNotice)) {
	i.mu.Lock()
	i.pendingObserver = fn
	i.mu.Unlock()
}

// defaultEnabledTools is the hard-coded set of tools that enter the intercept
// rule system when no intercept_enabled_tools setting has been saved.
var defaultEnabledTools = []string{
	"external:*",
	"Bash", "RunScript", "WebFetch", "web_search",
	"auth_matrix_replay", "http_diff_verify",
	"shell_open", "shell_send",
	"Write", "Edit", "MultiEdit",
}

// New creates an Interceptor backed by d. The rule cache is lazy-loaded on
// first use.
func New(d *db.DB) *Interceptor {
	return &Interceptor{db: d, pending: newPendingManager()}
}

// Invalidate clears the in-memory rule cache and the enabled-tools cache.
// The next call to Match or IsToolEnabled will reload from the database.
// Call this after any CRUD operation on rules or tool config.
func (i *Interceptor) Invalidate() {
	i.mu.Lock()
	i.cached = nil
	i.enabledTools = nil
	i.assetBlockRules = nil
	i.assetRulesReady = false
	i.assetRulesRevision++
	i.mu.Unlock()
}

func (i *Interceptor) loadLocked() error {
	rules, err := i.db.ListInterceptRules()
	if err != nil {
		return err
	}
	out := make([]compiledRule, 0, len(rules))
	for _, r := range rules {
		if !r.Enabled {
			continue
		}
		cr := compiledRule{InterceptRule: r}
		if r.MatchType == "regex" {
			re, err := regexp.Compile(r.Pattern)
			if err != nil {
				return fmt.Errorf("intercept rule %d: %w", r.ID, err)
			}
			cr.re = re
		}
		out = append(out, cr)
	}
	// Load enabled-tools set from settings, falling back to hard-coded defaults.
	val, ok, err := i.db.GetSetting("intercept_enabled_tools")
	if err != nil {
		return err
	}
	if !ok {
		m := make(map[string]bool, len(defaultEnabledTools))
		for _, n := range defaultEnabledTools {
			m[n] = true
		}
		i.enabledTools = m
	} else {
		var names []string
		if err := json.Unmarshal([]byte(val), &names); err != nil {
			return fmt.Errorf("intercept_enabled_tools: %w", err)
		} else {
			m := make(map[string]bool, len(names))
			for _, n := range names {
				m[n] = true
			}
			i.enabledTools = m
		}
	}
	i.cached = out
	return nil
}

func (i *Interceptor) rules() ([]compiledRule, error) {
	i.mu.RLock()
	if i.cached != nil {
		out := i.cached
		i.mu.RUnlock()
		return out, nil
	}
	i.mu.RUnlock()

	i.mu.Lock()
	defer i.mu.Unlock()
	if i.cached != nil {
		return i.cached, nil
	}
	if err := i.loadLocked(); err != nil {
		return nil, err
	}
	return i.cached, nil
}

// IsToolEnabled returns true if the named tool is in the intercept-enabled set
// (i.e. it should enter the rule-matching path). Uses the same double-check lock
// pattern as rules().
func (i *Interceptor) IsToolEnabled(name string) bool {
	enabled, err := i.CheckToolEnabled(name)
	return err != nil || enabled
}

// CheckToolEnabled distinguishes an administrator's disabled tool from a
// configuration that could not be loaded.
func (i *Interceptor) CheckToolEnabled(name string, defaultEnabled ...bool) (bool, error) {
	fallback := len(defaultEnabled) > 0 && defaultEnabled[0]
	i.mu.RLock()
	if i.enabledTools != nil {
		v := i.enabledTools[name] || (i.enabledTools["external:*"] && fallback)
		i.mu.RUnlock()
		return v, nil
	}
	i.mu.RUnlock()

	i.mu.Lock()
	defer i.mu.Unlock()
	if i.enabledTools == nil {
		if err := i.loadLocked(); err != nil {
			return false, err
		}
	}
	return i.enabledTools[name] || (i.enabledTools["external:*"] && fallback), nil
}

// GetEnabledTools returns the ordered list of tool names that are currently
// configured to enter the intercept rule system. When the setting has never been
// saved the hard-coded default list is returned.
func (i *Interceptor) GetEnabledTools() ([]string, error) {
	val, ok, err := i.db.GetSetting("intercept_enabled_tools")
	if err != nil {
		return nil, err
	}
	if !ok {
		out := make([]string, len(defaultEnabledTools))
		copy(out, defaultEnabledTools)
		return out, nil
	}
	var names []string
	if err := json.Unmarshal([]byte(val), &names); err != nil {
		return nil, err
	}
	return names, nil
}

// SetEnabledTools persists the list of tool names that should enter the intercept
// rule system, then invalidates the cache so the next call picks up the new list.
func (i *Interceptor) SetEnabledTools(tools []string) error {
	b, err := json.Marshal(tools)
	if err != nil {
		return err
	}
	if err := i.db.SetSetting("intercept_enabled_tools", string(b)); err != nil {
		return err
	}
	i.Invalidate()
	return nil
}

// Decision is the outcome of a successful rule match.
type Decision struct {
	ModelInput       json.RawMessage
	ModelInputDigest string
	ModelFallback    bool
	RuleName         string
	ConfigDigest     string
	ProfileID        int64
	Action           string // "allow" | "deny" | "ask"
	Message          string
	RuleID           int64
	TimeoutEnabled   bool
	TimeoutSeconds   int
	TimeoutAction    string // "deny" | "allow"
}

// --- LLM fallback judge ---

// Judge settings keys (stored in the settings KV table). See docs §3.
const (
	settingJudgeEnabled          = "llm_judge_enabled"
	settingJudgeMode             = "llm_judge_mode"
	settingJudgeProfileID        = "llm_judge_profile_id"
	settingJudgePrompt           = "llm_judge_prompt"
	settingJudgeTimeoutSecs      = "llm_judge_timeout_seconds"
	settingJudgeFailAction       = "llm_judge_fail_action"
	settingJudgeAskTimeoutSecs   = "llm_judge_ask_timeout_seconds"
	settingJudgeAskTimeoutAction = "llm_judge_ask_timeout_action"
	settingHTTPGateEnabled       = "intercept_http_gate_enabled"
	settingRiskPreset            = "intercept_risk_preset"
)

// Judge default values.
const (
	defaultJudgeMode             = "risk_only"
	defaultJudgeTimeoutSecs      = 15
	defaultJudgeFailAction       = "ask"
	defaultJudgeAskTimeoutSecs   = 300
	defaultJudgeAskTimeoutAction = "deny"
	defaultRiskPreset            = "balanced"
)

// JudgeConfig is the resolved LLM-fallback-judge & risk-governance configuration.
// Prompt is always non-empty (falls back to DefaultJudgePrompt).
type JudgeConfig struct {
	Enabled           bool   `json:"enabled"`
	Mode              string `json:"mode"`       // "off" | "risk_only" | "all"
	ProfileID         int64  `json:"profile_id"` // 0 = follow active/default
	Prompt            string `json:"prompt"`
	TimeoutSeconds    int    `json:"timeout_seconds"`
	FailAction        string `json:"fail_action"` // allow|ask|deny
	AskTimeoutSeconds int    `json:"ask_timeout_seconds"`
	AskTimeoutAction  string `json:"ask_timeout_action"` // allow|deny
	HTTPGateEnabled   bool   `json:"http_gate_enabled"`
	RiskPreset        string `json:"risk_preset"` // "strict" | "balanced" | "relaxed"

	explicitEnabled bool // true when llm_judge_enabled or llm_judge_mode was explicitly persisted
}

// judgeConfig reads the judge configuration from settings, applying defaults for
// missing/invalid keys. Read fresh on each fallback judgement — the LLM call that
// follows dwarfs a few KV reads, and freshness avoids a cache-invalidation path.
func (i *Interceptor) LoadJudgeConfig() (JudgeConfig, error) {
	values, err := i.db.GetSettings([]string{settingJudgeEnabled, settingJudgeMode, settingJudgeProfileID,
		settingJudgePrompt, settingJudgeTimeoutSecs, settingJudgeFailAction,
		settingJudgeAskTimeoutSecs, settingJudgeAskTimeoutAction,
		settingHTTPGateEnabled, settingRiskPreset})
	if err != nil {
		return JudgeConfig{}, err
	}
	integer := func(key string, def int) int {
		v, ok := values[key]
		if !ok {
			return def
		}
		n, parseErr := strconv.Atoi(strings.TrimSpace(v))
		if parseErr != nil {
			err = fmt.Errorf("%s: %w", key, parseErr)
		}
		return n
	}
	choice := func(key, def string, allowed ...string) string {
		v, ok := values[key]
		if !ok {
			return def
		}
		for _, candidate := range allowed {
			if strings.TrimSpace(v) == candidate {
				return candidate
			}
		}
		err = fmt.Errorf("invalid %s", key)
		return def
	}
	_, hasEnabled := values[settingJudgeEnabled]
	_, hasMode := values[settingJudgeMode]
	enabledStr := choice(settingJudgeEnabled, "true", "true", "false", "1", "0")
	enabled := enabledStr == "true" || enabledStr == "1"
	mode := choice(settingJudgeMode, "", "off", "risk_only", "all")
	switch {
	case !hasEnabled && !hasMode:
		// Default ON in selective risk_only mode (zero cost for pure read-only recon).
		enabled = true
		mode = defaultJudgeMode
	case hasMode && mode != "":
		enabled = mode != "off"
	case hasEnabled && enabled:
		// Legacy explicit opt-in without llm_judge_mode preserved as "all".
		mode = "all"
	default:
		mode = "off"
	}
	httpGateStr := choice(settingHTTPGateEnabled, "true", "true", "false", "1", "0")
	c := JudgeConfig{
		Enabled:           enabled,
		Mode:              mode,
		ProfileID:         int64(integer(settingJudgeProfileID, 0)),
		TimeoutSeconds:    integer(settingJudgeTimeoutSecs, defaultJudgeTimeoutSecs),
		FailAction:        choice(settingJudgeFailAction, defaultJudgeFailAction, "allow", "ask", "deny"),
		AskTimeoutSeconds: integer(settingJudgeAskTimeoutSecs, defaultJudgeAskTimeoutSecs),
		AskTimeoutAction:  choice(settingJudgeAskTimeoutAction, defaultJudgeAskTimeoutAction, "allow", "deny"),
		HTTPGateEnabled:   httpGateStr == "true" || httpGateStr == "1",
		RiskPreset:        choice(settingRiskPreset, defaultRiskPreset, "strict", "balanced", "relaxed"),
		explicitEnabled:   hasEnabled || hasMode,
	}
	// Prompt: stored value if non-empty, else the built-in template.
	if v := values[settingJudgePrompt]; strings.TrimSpace(v) != "" {
		c.Prompt = v
	} else {
		c.Prompt = DefaultJudgePrompt
	}
	if c.TimeoutSeconds <= 0 {
		c.TimeoutSeconds = defaultJudgeTimeoutSecs
	}
	if c.AskTimeoutSeconds <= 0 {
		c.AskTimeoutSeconds = defaultJudgeAskTimeoutSecs
	}
	return c, err
}

// GetJudgeConfig returns the resolved judge configuration for the API/UI. Prompt
// is the effective prompt (built-in template when unset), so the UI can prefill.
func (i *Interceptor) GetJudgeConfig() JudgeConfig {
	c, _ := i.LoadJudgeConfig()
	return c
}

// SetJudgeConfig persists the judge configuration. An empty Prompt clears the
// override (the built-in template is used again).
func (i *Interceptor) SetJudgeConfig(c JudgeConfig) error {
	if c.FailAction == "" {
		c.FailAction = defaultJudgeFailAction
	}
	if c.AskTimeoutAction == "" {
		c.AskTimeoutAction = defaultJudgeAskTimeoutAction
	}
	if c.TimeoutSeconds <= 0 {
		c.TimeoutSeconds = defaultJudgeTimeoutSecs
	}
	if c.AskTimeoutSeconds <= 0 {
		c.AskTimeoutSeconds = defaultJudgeAskTimeoutSecs
	}
	if c.FailAction != "allow" && c.FailAction != "ask" && c.FailAction != "deny" {
		return fmt.Errorf("invalid fail_action")
	}
	if c.AskTimeoutAction != "allow" && c.AskTimeoutAction != "deny" {
		return fmt.Errorf("invalid ask_timeout_action")
	}
	mode := strings.TrimSpace(c.Mode)
	switch mode {
	case "":
		if c.Enabled {
			mode = "all"
		} else {
			mode = "off"
		}
	case "off":
		c.Enabled = false
	case "risk_only", "all":
		c.Enabled = true
	default:
		return fmt.Errorf("invalid mode")
	}
	preset := strings.TrimSpace(c.RiskPreset)
	if preset == "" {
		preset = defaultRiskPreset
	}
	if preset != "strict" && preset != "balanced" && preset != "relaxed" {
		return fmt.Errorf("invalid risk_preset")
	}
	// Store the prompt only when it differs from the built-in template, so version
	// updates to DefaultJudgePrompt flow through for users who never customized it.
	promptToStore := ""
	if strings.TrimSpace(c.Prompt) != "" && strings.TrimSpace(c.Prompt) != strings.TrimSpace(DefaultJudgePrompt) {
		promptToStore = c.Prompt
	}
	return i.db.SetSettings(map[string]string{
		settingJudgeEnabled:          strconv.FormatBool(c.Enabled),
		settingJudgeMode:             mode,
		settingJudgeProfileID:        strconv.FormatInt(c.ProfileID, 10),
		settingJudgePrompt:           promptToStore,
		settingJudgeTimeoutSecs:      strconv.Itoa(c.TimeoutSeconds),
		settingJudgeFailAction:       c.FailAction,
		settingJudgeAskTimeoutSecs:   strconv.Itoa(c.AskTimeoutSeconds),
		settingJudgeAskTimeoutAction: c.AskTimeoutAction,
		settingHTTPGateEnabled:       strconv.FormatBool(c.HTTPGateEnabled),
		settingRiskPreset:            preset,
	})
}

// Judge runs the LLM fallback judge for a tool call that matched no rule. It
// returns (Decision, true) when the judge produced a terminal verdict, or
// (Decision{}, false) when the fallback is disabled or not wired (caller then
// keeps the current behavior: allow). On model error or an unparseable reply it
// falls back to the configured FailAction. Ask verdicts carry the human-approval
// timeout so the existing HandleAsk consumes them unchanged.
func (i *Interceptor) Judge(ctx context.Context, tool string, arguments json.RawMessage) (Decision, bool) {
	cfg, configErr := i.LoadJudgeConfig()
	if configErr != nil {
		return Decision{Action: "deny", Message: "模型审批配置不可用: " + configErr.Error()}, true
	}
	i.mu.RLock()
	rv := i.reviewer
	i.mu.RUnlock()
	if !cfg.Enabled || cfg.Mode == "off" {
		return Decision{}, false
	}
	if cfg.Mode == "risk_only" {
		risk := ClassifyRisk(tool, arguments)
		if !risk.NeedsJudge {
			return Decision{}, false
		}
		if cfg.RiskPreset == "relaxed" && risk.Level != "critical" {
			return Decision{}, false
		}
	}
	if rv == nil {
		if !cfg.explicitEnabled {
			return Decision{}, false
		}
		return Decision{Action: "deny", Message: "模型审批尚未就绪"}, true
	}

	cctx := ctx
	if cfg.TimeoutSeconds > 0 {
		var cancel context.CancelFunc
		cctx, cancel = context.WithTimeout(ctx, time.Duration(cfg.TimeoutSeconds)*time.Second)
		defer cancel()
	}

	input, contextErr := BuildReviewInput(cctx, tool, arguments)
	cfg.Prompt = EffectiveJudgePrompt(cfg.Prompt)
	var out Decision
	var err error
	var modelInput []byte
	if contextErr != nil {
		// Invalid current arguments cannot be reviewed faithfully, regardless of
		// the configured model-failure strategy. A human must resolve the input.
		out = Decision{Action: "ask", ModelFallback: true, Message: "审查上下文不完整，需要人工确认：" + contextErr.Error()}
	} else {
		modelInput, _ = json.Marshal(input)
		out, err = rv(cctx, cfg.ProfileID, cfg.Prompt, input)
	}
	if err != nil {
		out = Decision{ProfileID: out.ProfileID, ModelFallback: true, Action: cfg.FailAction, Message: "模型审批失败,按失败策略处理: " + err.Error()}
	}
	switch out.Action {
	case "allow", "ask", "deny":
		// valid verdict
	default:
		out = Decision{ProfileID: out.ProfileID, ModelFallback: true, Action: cfg.FailAction, Message: "模型输出无法解析,按失败策略处理"}
	}
	// A model verdict never carries a rule; keep RuleID 0 (→ NULL) for history.
	out.RuleID = 0
	if len(modelInput) > 0 {
		out.ModelInput = modelInput
		out.ModelInputDigest = digestInput(modelInput)
	}
	if out.ProfileID != 0 {
		cfg.ProfileID = out.ProfileID
	}
	out.ProfileID = cfg.ProfileID
	configJSON, _ := json.Marshal(cfg)
	out.ConfigDigest = digestInput(configJSON)
	if out.Message == "" {
		out.Message = "[模型] " + judgeActionLabel(out.Action)
	} else if !strings.HasPrefix(out.Message, "[模型]") {
		out.Message = "[模型] " + out.Message
	}
	if out.Action == "ask" {
		out.TimeoutEnabled = true
		out.TimeoutSeconds = cfg.AskTimeoutSeconds
		out.TimeoutAction = cfg.AskTimeoutAction
	}
	return out, true
}

func judgeActionLabel(action string) string {
	switch action {
	case "allow":
		return "放行"
	case "deny":
		return "拦截"
	case "ask":
		return "转人工审批"
	default:
		return action
	}
}

// Match evaluates the rule list (priority DESC) against a tool call.
// Returns (Decision, true) for the first matching enabled rule, or
// (Decision{}, false) if no rule matches.
func (i *Interceptor) Match(toolName string, input []byte) (Decision, bool) {
	rules, err := i.rules()
	if err != nil {
		return Decision{Action: "deny", Message: "拦截配置不可用: " + err.Error()}, true
	}
	if len(rules) == 0 {
		return Decision{}, false
	}
	skipInput := IsBenignDocWrite(toolName, input)
	sanitized := ""
	normalized := ""
	if !skipInput {
		sanitized = SanitizeWriteInputForMatch(toolName, input)
		normalized = NormalizeForMatch(sanitized)
	}
	for _, r := range rules {
		if ruleMatchesNormalized(r, toolName, sanitized, normalized, skipInput) {
			msg := r.Message
			if msg == "" {
				msg = defaultMessage(r.Action, r.Name)
			}
			configJSON, _ := json.Marshal(r.InterceptRule)
			return Decision{
				RuleName: r.Name, ConfigDigest: digestInput(configJSON),
				Action:         r.Action,
				Message:        msg,
				RuleID:         r.ID,
				TimeoutEnabled: r.TimeoutEnabled,
				TimeoutSeconds: r.TimeoutSeconds,
				TimeoutAction:  r.TimeoutAction,
			}, true
		}
	}
	return Decision{}, false
}

func ruleMatchesNormalized(r compiledRule, toolName, sanitized, normalized string, skipInput bool) bool {
	switch r.MatchTarget {
	case "tool_name":
		if r.MatchType == "regex" {
			return r.re != nil && r.re.MatchString(toolName)
		}
		return strings.Contains(toolName, r.Pattern)
	case "tool_input":
		if skipInput {
			return false
		}
		if r.MatchType == "regex" {
			if r.re == nil {
				return false
			}
			return r.re.MatchString(sanitized) || (normalized != sanitized && r.re.MatchString(normalized))
		}
		return strings.Contains(sanitized, r.Pattern) || (normalized != sanitized && strings.Contains(normalized, r.Pattern))
	default:
		return false
	}
}

func (i *Interceptor) cachedAssetBlockRules() ([]db.AssetInterceptRule, error) {
	if i.db == nil {
		return nil, fmt.Errorf("资产规则存储不可用")
	}
	i.mu.RLock()
	if i.assetRulesReady {
		out := i.assetBlockRules
		i.mu.RUnlock()
		return out, nil
	}
	revision := i.assetRulesRevision
	i.mu.RUnlock()
	rules, err := i.db.ListAssetInterceptRules()
	if err != nil {
		return nil, err
	}
	i.mu.Lock()
	defer i.mu.Unlock()
	if revision != i.assetRulesRevision {
		return nil, fmt.Errorf("资产规则正在更新")
	}
	if !i.assetRulesReady {
		i.assetBlockRules = rules
		i.assetRulesReady = true
	} else {
		rules = i.assetBlockRules
	}
	return rules, nil
}

func (i *Interceptor) checkProxyAssetIntercept(ctx context.Context, rawURL string, resolvedIPs ...string) (allowed bool, reason string) {
	u, err := url.Parse(rawURL)
	if err != nil || u.Hostname() == "" {
		return false, "无法验证目标地址"
	}
	host := strings.ToLower(strings.TrimSpace(u.Hostname()))
	if host == "" {
		return false, "无法验证目标地址"
	}
	var domains, ips []string
	if ip := net.ParseIP(host); ip != nil {
		ips = []string{ip.String()}
	} else {
		domains = []string{host}
	}
	urls := []string{rawURL}
	ips = append(ips, resolvedIPs...)
	for _, ip := range resolvedIPs {
		pinned := *u
		pinned.Host = ip
		if strings.Contains(ip, ":") {
			pinned.Host = "[" + ip + "]"
		}
		if u.Port() != "" {
			pinned.Host = net.JoinHostPort(ip, u.Port())
		}
		urls = append(urls, pinned.String())
	}
	blockRules, err := i.cachedAssetBlockRules()
	if err != nil {
		return false, "无法加载全局资产规则"
	}
	var allowRules []db.AssetInterceptRule
	if taskIDStr, _ := taskInfoFromCtx(ctx); taskIDStr != "" {
		if tid, parseErr := strconv.ParseInt(taskIDStr, 10, 64); parseErr == nil && tid > 0 {
			tb, ta, splitErr := i.db.Assets().TaskInterceptRulesSplit(tid)
			if splitErr != nil {
				return false, "无法加载任务资产规则"
			}
			merged := make([]db.AssetInterceptRule, 0, len(blockRules)+len(tb))
			merged = append(merged, blockRules...)
			blockRules = append(merged, tb...)
			allowRules = ta
		}
	}
	dec := db.EvaluateAssetGate(blockRules, allowRules, domains, ips, urls)
	return dec.Allowed, dec.Reason
}

// EvaluateHTTPRequest enforces the outbound HTTP proxy risk gate (Layer 4).
// It inspects live HTTP requests before they leave the proxy so dynamically
// constructed URLs or scripts that read endpoints from files cannot bypass
// static tool-input checks.
func (i *Interceptor) EvaluateHTTPRequest(ctx context.Context, method, rawURL string, resolvedIPs ...string) (allowed bool, statusCode int, reason string) {
	// Scope/blacklist enforcement always runs before outbound proxy forwarding,
	// regardless of whether LLM risk-judge HTTP gate is toggled.
	if ok, blockReason := i.checkProxyAssetIntercept(ctx, rawURL, resolvedIPs...); !ok {
		payload, _ := json.Marshal(map[string]any{"method": method, "url": rawURL})
		msg := "[资产禁测边界拦截] " + blockReason
		if i.db != nil {
			i.Log(ctx, 0, Decision{Action: "deny", RuleName: "asset_intercept", Message: msg}, "http_proxy", payload, "denied")
		}
		return false, 403, msg
	}
	if method == "CONNECT" {
		return true, 0, ""
	}
	cfg, cfgErr := i.LoadJudgeConfig()
	if cfgErr != nil {
		return false, 503, "无法加载 HTTP 拦截配置"
	}
	if !cfg.HTTPGateEnabled {
		return true, 0, ""
	}
	method = strings.ToUpper(strings.TrimSpace(method))
	path := rawURL
	if u, err := url.Parse(rawURL); err == nil && u.Path != "" {
		path = u.Path
		if u.RawQuery != "" {
			path += "?" + u.RawQuery
		}
	}
	payload, _ := json.Marshal(map[string]any{
		"method": method,
		"url":    rawURL,
		"path":   path,
	})
	isSafeMethod := method == "GET" || method == "HEAD" || method == "OPTIONS"

	dec, matched := i.Match("http_proxy", payload)
	if matched {
		switch dec.Action {
		case "allow":
			return true, 0, ""
		case "deny":
			i.Log(ctx, 0, dec, "http_proxy", payload, "denied")
			return false, 403, dec.Message
		case "ask":
			if cfg.RiskPreset == "relaxed" {
				return true, 0, ""
			}
			if !i.HandleAsk(ctx, 0, dec, "http_proxy", payload) {
				return false, 403, "人工审批未通过（" + dec.Message + "）"
			}
			return true, 0, ""
		}
	}

	risk := ClassifyRisk("http_proxy", payload)
	if isSafeMethod && risk.Level != "critical" && risk.Level != "high" {
		return true, 0, ""
	}
	if risk.Domain == "R1" {
		dec := Decision{
			Action:   "deny",
			RuleName: risk.DomainLabel,
			Message:  "[HTTP代理风险闸门] " + risk.DomainLabel + "：" + method + " " + path,
		}
		i.Log(ctx, 0, dec, "http_proxy", payload, "denied")
		return false, 403, dec.Message
	}
	if cfg.RiskPreset != "relaxed" && (risk.Domain == "R2" || risk.Domain == "R3" || risk.Domain == "R4" || risk.Domain == "R5") {
		dec := Decision{
			Action:         "ask",
			RuleName:       risk.DomainLabel,
			Message:        "[HTTP代理风险闸门] 检测到高危目标请求（" + risk.DomainLabel + "）：" + method + " " + path,
			TimeoutEnabled: true,
			TimeoutSeconds: cfg.AskTimeoutSeconds,
			TimeoutAction:  cfg.AskTimeoutAction,
		}
		if !i.HandleAsk(ctx, 0, dec, "http_proxy", payload) {
			return false, 403, "人工审批未通过（" + dec.Message + "）"
		}
		return true, 0, ""
	}
	return true, 0, ""
}

func defaultMessage(action, name string) string {
	switch action {
	case "deny":
		return "拦截规则 [" + name + "] 禁止执行此工具"
	case "ask":
		return "拦截规则 [" + name + "] 要求用户审批，请等待"
	default:
		return ""
	}
}

// Log records an allow/deny rule or model decision into intercept_pending as an ALREADY-decided
// row (status = "allowed" | "denied"), for observability. Unlike HandleAsk it does NOT
// block and needs no user action — it makes explicit review decisions visible on the history
// page (GET /api/intercept/history) and the task's intercept list. Best-effort: a DB
// error is swallowed so logging never changes the tool call's outcome. The pending list
// (status='pending') is unaffected, so it still shows only asks awaiting a decision.
func (i *Interceptor) Log(ctx context.Context, convID int64, dec Decision, toolName string, input []byte, status string) {
	_ = i.LogChecked(ctx, convID, dec, toolName, input, status)
}

// LogChecked persists authorization before an external action may start.
func (i *Interceptor) LogChecked(ctx context.Context, convID int64, dec Decision, toolName string, input []byte, status string) error {
	taskID, agentName := taskInfoFromCtx(ctx)
	audit := auditFor(ctx, dec, input, status)
	id, err := i.db.CreateDecidedIntercept(dec.RuleID, convID, taskID, agentName, toolName, input, status, dec.Message, audit)
	if err == nil {
		i.bindResult(ctx, id, audit, toolName)
	}
	return err
}

// HandleAsk creates a pending approval record and blocks until the user decides
// (via /api/intercept/pending/{id}/decide) or the per-rule timeout elapses.
// Returns true if the user approved.
//
// convID == 0 means no active conversation (background pentest task). The
// pending record is still created (conversation_id = NULL) so the approvals
// page shows it and the sidebar badge lights up. The worker thread blocks just
// like in a chat session — the user must visit the approvals page to unblock it.
func (i *Interceptor) HandleAsk(ctx context.Context, convID int64, dec Decision, toolName string, input []byte) bool {
	finish := BeginPhase(ctx, "approval")
	defer finish()
	ctx, cancel := approvalContext(ctx)
	defer cancel()
	if ctx.Err() != nil {
		return false
	}
	ruleID := dec.RuleID
	taskID, agentName := taskInfoFromCtx(ctx)
	taskEmit := taskEmitFromCtx(ctx)

	audit := auditFor(ctx, dec, input, "pending")
	// Serialize visibility of the persisted request and its live waiter with
	// Decide, including callers polling immediately after INSERT commits.
	i.pending.mu.Lock()
	pendingID, err := i.db.CreateInterceptPending(ruleID, convID, taskID, agentName, toolName, input, dec.Message, audit)
	if err != nil {
		i.pending.mu.Unlock()
		return false
	}
	ch := make(chan bool, 1)
	i.pending.ch[pendingID] = ch
	i.pending.mu.Unlock()

	i.bindResult(ctx, pendingID, audit, toolName)
	defer i.pending.remove(pendingID)

	notice := PendingNotice{
		PendingID: pendingID,
		TaskID:    taskID,
		IntentID:  intentFromCtx(ctx),
		AgentName: agentName,
		ToolName:  toolName,
		Reason:    dec.Message,
		CreatedAt: time.Now(),
	}
	if hooks, ok := approvalPauseHooksFromCtx(ctx); ok {
		if hooks.onEnter != nil {
			hooks.onEnter(notice)
		}
		if hooks.onExit != nil {
			defer hooks.onExit(pendingID)
		}
	}
	i.mu.RLock()
	obs := i.pendingObserver
	i.mu.RUnlock()
	if obs != nil {
		go obs(notice)
	}
	// Polling clients can decide after INSERT commits but before the channel is
	// registered. Re-read after registration so that decision cannot be lost;
	// later decisions will be delivered through ch.
	if saved, err := i.db.GetInterceptDetail(pendingID); err == nil && saved != nil && saved.Status != "pending" {
		return saved.Status == "allowed" || (saved.Audit != nil && saved.Audit.EffectiveAction == "allow")
	}

	detail, _ := json.Marshal(map[string]any{
		"pending_id": pendingID,
		"tool":       toolName,
		"input":      json.RawMessage(input),
	})
	activity := db.Activity{
		Kind:    "intercept_request",
		Summary: fmt.Sprintf("工具 %s 请求审批 (#%d)", toolName, pendingID),
		Detail:  string(detail),
	}

	if convID != 0 {
		// Chat session: write inline card to the conversation stream.
		_, _ = i.db.AppendConvActivity(convID, activity)
	} else if taskEmit != nil {
		// Task worker: emit to the exploration activity stream so it appears
		// inline in the session transcript (the emit fn stamps NodeID + Worker).
		taskEmit(activity)
	}

	if !dec.TimeoutEnabled {
		// No timeout: wait indefinitely until user decides or worker stops.
		select {
		case allowed := <-ch:
			return allowed && ctx.Err() == nil
		case <-ctx.Done():
			_, _ = i.db.ResolveIntercept(pendingID, "denied", "deny", "工作已取消")
			if err := i.db.CompleteIntercept(pendingID, audit.RunID, audit.ToolUseID, "not_executed", "执行前工作已取消", false); err != nil {
				log.Printf("[intercept] cancelled execution result update failed (approval=%d): %v", pendingID, err)
			}
			return false
		}
	}

	secs := dec.TimeoutSeconds
	if secs <= 0 {
		secs = 60
	}
	timer := time.NewTimer(time.Duration(secs) * time.Second)
	defer timer.Stop()
	select {
	case allowed := <-ch:
		return allowed && ctx.Err() == nil
	case <-timer.C:
		allowed := dec.TimeoutAction == "allow"
		action := "deny"
		if allowed {
			action = "allow"
		}
		resolved, err := i.db.ResolveIntercept(pendingID, "timeout", action, "审批超时，按超时策略处理")
		if err != nil {
			return false
		}
		if !resolved {
			detail, err := i.db.GetInterceptDetail(pendingID)
			return err == nil && detail != nil && (detail.Status == "allowed" || (detail.Audit != nil && detail.Audit.EffectiveAction == "allow"))
		}
		return allowed
	case <-ctx.Done():
		_, _ = i.db.ResolveIntercept(pendingID, "denied", "deny", "工作已取消")
		if err := i.db.CompleteIntercept(pendingID, audit.RunID, audit.ToolUseID, "not_executed", "执行前工作已取消", false); err != nil {
			log.Printf("[intercept] cancelled execution result update failed (approval=%d): %v", pendingID, err)
		}
		return false
	}
}

var ErrAlreadyDecided = errors.New("审批已处理或不存在，请刷新记录")

// Decide resolves a pending request. Called by the HTTP decide endpoint.
func (i *Interceptor) Decide(pendingID int64, allowed bool) error {
	i.pending.mu.Lock()
	defer i.pending.mu.Unlock()
	ch, live := i.pending.ch[pendingID]
	if !live {
		return ErrAlreadyDecided
	}
	status := "denied"
	if allowed {
		status = "allowed"
	}
	action, reason := "deny", "人工拒绝执行"
	if allowed {
		action, reason = "allow", "人工允许执行"
	}
	resolved, err := i.db.ResolveIntercept(pendingID, status, action, reason)
	if err != nil {
		return err
	}
	if !resolved {
		return ErrAlreadyDecided
	}
	delete(i.pending.ch, pendingID)
	ch <- allowed
	return nil
}
