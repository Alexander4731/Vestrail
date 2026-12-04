// Package enrich is the engine-side (non-AI) asset auto-completion layer described
// in docs/资产模型与自动关联设计.md §5: an async worker pool that resolves domains
// (dnsx) and probes web assets (HTTP, through the recording proxy) and writes the
// results back into the asset graph — creating IP/port nodes, resolves/exposes
// edges, and filling HTTP metadata. Production triggers come only from explicitly
// inserted domains and HTTP services; current global/task asset gates are checked
// before network work. Derived assets never recursively trigger enrichment.
package enrich

import (
	"context"
	"crypto/tls"
	"fmt"
	"html"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Alexander4731/Vestrail/db"

	"github.com/miekg/dns"
	"github.com/projectdiscovery/dnsx/libs/dnsx"
)

type jobKind int

const (
	jobDNS  jobKind = iota // resolve a domain
	jobHTTP                // probe a web asset (site)
)

type job struct {
	kind   jobKind
	id     int64  // asset id (domain for DNS, site for HTTP)
	arg    string // host (DNS) or url (HTTP)
	taskID int64
	gated  bool
}

// Engine owns the resolver, the proxy-routed HTTP client, and the worker pool.
type Engine struct {
	as     *db.AssetStore
	resolv *dnsx.DNSX
	client *http.Client

	jobs    chan job
	cool    sync.Map // dedup/cooldown: "kind:id" -> time.Time (last run)
	coolMu  sync.Mutex
	once    sync.Once
	closed  chan struct{}
	queueMu sync.Mutex
	ctx     context.Context
	cancel  context.CancelFunc
	workers sync.WaitGroup
	done    chan struct{}
}

const (
	cooldown    = 5 * time.Minute
	httpTimeout = 12 * time.Second
	queueSize   = 1024
	// dnsx has no context-aware query API. The ordinary three-question,
	// three-attempt, four-second budget is 36 seconds; TCP fallback or blocked
	// persistence may take longer. This is a shutdown budget, not a DNS bound.
	ShutdownTimeout = 45 * time.Second
)

// New builds the engine. proxy() returns the recording-proxy address to route HTTP
// probes through (so they land in the traffic store), evaluated per request so the
// runtime traffic-capture toggle takes effect live; "" = direct. Returns a usable
// engine even if the resolver fails to init (DNS becomes a no-op).
func New(as *db.AssetStore, proxy func() string, workers int) *Engine {
	if workers <= 0 {
		workers = 4
	}
	resolv, err := dnsx.New(dnsx.Options{
		BaseResolvers: dnsx.DefaultResolvers,
		MaxRetries:    3,
		QuestionTypes: []uint16{dns.TypeA, dns.TypeAAAA, dns.TypeCNAME},
		Timeout:       4 * time.Second,
	})
	if err != nil {
		log.Printf("[enrich] dnsx 初始化失败，DNS 解析停用：%v", err)
		resolv = nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	e := &Engine{
		as:     as,
		resolv: resolv,
		client: buildClient(proxy),
		jobs:   make(chan job, queueSize),
		closed: make(chan struct{}),
		ctx:    ctx,
		cancel: cancel,
		done:   make(chan struct{}),
	}
	e.workers.Add(workers)
	for i := 0; i < workers; i++ {
		go e.worker()
	}
	return e
}

// buildClient returns an HTTP client that dials via the recording proxy (resolved
// per-request via proxy(), so the traffic-capture toggle applies live) and skips
// TLS verification (the proxy re-signs with its MITM CA; targets are often
// self-signed — this is a pentest probe).
func buildClient(proxy func() string) *http.Client {
	tr := &http.Transport{
		TLSClientConfig:     &tls.Config{InsecureSkipVerify: true},
		DisableKeepAlives:   true,
		TLSHandshakeTimeout: httpTimeout,
	}
	if proxy != nil {
		tr.Proxy = func(*http.Request) (*url.URL, error) {
			p := proxy()
			if p == "" {
				return nil, nil // direct
			}
			return url.Parse(p)
		}
	}
	return &http.Client{
		Transport: tr,
		Timeout:   httpTimeout,
		// cap redirects; keep them within scope by re-checking at probe time
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

// EnrichAsset accepts only a persisted, explicitly inserted domain or HTTP service.
// Loading the canonical value prevents a caller from pairing an allowed asset ID
// with a different network target. Asset insertion itself remains successful when
// best-effort enrichment cannot run.
func (e *Engine) EnrichAsset(taskID, id int64) {
	if e == nil || e.as == nil || id <= 0 {
		return
	}
	assets, err := e.as.GetByIDs([]int64{id})
	if err != nil {
		log.Printf("[enrich] asset lookup id=%d: %v", id, err)
		return
	}
	if len(assets) != 1 {
		return
	}
	a := assets[0]
	j := job{id: id, taskID: taskID, gated: true}
	switch a.Type {
	case "root_domain", "subdomain":
		j.kind, j.arg = jobDNS, strings.TrimSuffix(a.Domain, ".")
		if net.ParseIP(j.arg) != nil || strings.ContainsAny(j.arg, "/:@ \t\r\n") {
			return
		}
	case "service":
		u, err := url.Parse(a.URL)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" {
			return
		}
		j.kind, j.arg = jobHTTP, a.URL
	default:
		return
	}
	e.enqueue(j)
}

// ResolveDomain and ProbeSite are low-level triggers. Production callers use
// EnrichAsset so canonical targets and current asset gates are enforced.
func (e *Engine) ResolveDomain(id int64, host string) {
	e.enqueue(job{kind: jobDNS, id: id, arg: host})
}

// ProbeSite enqueues an HTTP probe for a web-asset (site). rawURL is the site URL.
func (e *Engine) ProbeSite(id int64, rawURL string) {
	e.enqueue(job{kind: jobHTTP, id: id, arg: rawURL})
}

func (e *Engine) enqueue(j job) {
	if e == nil || id0(j.id) || j.arg == "" {
		return
	}
	e.queueMu.Lock()
	select {
	case <-e.closed:
		e.queueMu.Unlock()
		return
	default:
	}
	queued := false
	select {
	case e.jobs <- j:
		queued = true
	default:
	}
	e.queueMu.Unlock()
	if !queued { // queue full → drop (best-effort enrichment)
		log.Printf("[enrich] 队列已满，丢弃任务 kind=%d id=%d", j.kind, j.id)
	}
}

func id0(id int64) bool { return id <= 0 }

// Close stops workers with a bounded wait, retaining the existing void API.
func (e *Engine) Close() {
	if e == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), ShutdownTimeout)
	defer cancel()
	if err := e.CloseContext(ctx); err != nil {
		log.Printf("[enrich] shutdown: %v", err)
	}
}

// CloseContext cancels active HTTP requests and waits for worker completion.
// DNS and already-started database calls may not honor cancellation, so callers
// keep the stores open when the supplied deadline expires and can retry closing.
func (e *Engine) CloseContext(ctx context.Context) error {
	if e == nil {
		return nil
	}
	e.once.Do(func() {
		e.queueMu.Lock()
		e.cancel()
		close(e.closed)
	drain:
		for {
			select {
			case <-e.jobs:
			default:
				break drain
			}
		}
		e.queueMu.Unlock()
		e.client.CloseIdleConnections()
		go func() {
			e.workers.Wait()
			e.cool.Clear()
			close(e.done)
		}()
	})
	select {
	case <-e.done:
		return nil
	default:
	}
	select {
	case <-e.done:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("enrichment workers did not stop: %w", ctx.Err())
	}
}

func (e *Engine) worker() {
	defer e.workers.Done()
	for {
		select {
		case <-e.closed:
			return
		case j := <-e.jobs:
			if e.ctx.Err() != nil {
				return
			}
			if j.gated && !e.allowed(j) {
				continue
			}
			if e.onCooldown(j) {
				continue
			}
			switch j.kind {
			case jobDNS:
				e.doDNS(j.taskID, j.arg)
			case jobHTTP:
				e.doHTTP(j.taskID, j.arg)
			}
		}
	}
}

// onCooldown returns true (skip) if this (kind,id) ran within the cooldown window.
func (e *Engine) onCooldown(j job) bool {
	e.coolMu.Lock()
	defer e.coolMu.Unlock()
	key := string(rune(j.kind)) + ":" + itoa(j.taskID) + ":" + itoa(j.id)
	if v, ok := e.cool.Load(key); ok {
		if t, ok := v.(time.Time); ok && time.Since(t) < cooldown {
			return true
		}
	}
	e.cool.Store(key, time.Now())
	return false
}

func (e *Engine) allowed(j job) bool {
	if e.as == nil || e.ctx.Err() != nil {
		return false
	}
	assets, err := e.as.GetByIDs([]int64{j.id})
	if err != nil || len(assets) != 1 {
		return false
	}
	a := assets[0]
	if (j.kind == jobDNS && strings.TrimSuffix(a.Domain, ".") != j.arg) || (j.kind == jobHTTP && a.URL != j.arg) {
		return false
	}
	hits, err := e.as.CheckAssetsIntercept(j.taskID, []int64{j.id})
	if err != nil {
		log.Printf("[enrich] asset gate id=%d: %v", j.id, err)
		return false
	}
	if len(hits) != 0 {
		log.Printf("[enrich] asset gate id=%d: %s", j.id, hits[0].Reason)
		return false
	}
	return true
}

func itoa(n int64) string { return strconv.FormatInt(n, 10) }

// ---- DNS ----

func (e *Engine) doDNS(taskID int64, host string) {
	if e.resolv == nil {
		return
	}
	data, err := e.resolv.QueryMultiple(host)
	if err != nil || data == nil || e.ctx.Err() != nil {
		return
	}
	ips := uniq(append(append([]string{}, data.A...), data.AAAA...))
	// Upsert resolved IPs into the asset store.
	for _, ip := range ips {
		if e.ctx.Err() != nil {
			return
		}
		_, _ = e.as.UpsertIP(db.UpsertIPReq{
			IP:           ip,
			BoundDomains: []string{host},
			TaskID:       taskID,
		})
	}
	// Record A records as subdomains if host looks like a subdomain.
	for _, a := range data.A {
		if e.ctx.Err() != nil {
			return
		}
		_, _ = e.as.UpsertSubdomain(db.UpsertSubdomainReq{
			Domain:      host,
			RecordType:  "A",
			RecordValue: []string{a},
			TaskID:      taskID,
		})
	}
	for _, aaaa := range data.AAAA {
		if e.ctx.Err() != nil {
			return
		}
		_, _ = e.as.UpsertSubdomain(db.UpsertSubdomainReq{
			Domain:      host,
			RecordType:  "AAAA",
			RecordValue: []string{aaaa},
			TaskID:      taskID,
		})
	}
	for _, cname := range data.CNAME {
		if e.ctx.Err() != nil {
			return
		}
		_, _ = e.as.UpsertSubdomain(db.UpsertSubdomainReq{
			Domain:      host,
			RecordType:  "CNAME",
			RecordValue: []string{cname},
			TaskID:      taskID,
		})
	}
}

// ---- HTTP probe ----

var reTitle = regexp.MustCompile(`(?is)<title[^>]*>(.*?)</title>`)

func (e *Engine) doHTTP(taskID int64, rawURL string) {
	host := hostOf(rawURL)
	if host == "" {
		return
	}
	req, err := http.NewRequestWithContext(e.ctx, "GET", rawURL, nil)
	if err != nil {
		return
	}
	req.Header.Set("User-Agent", "vestrail-enrich/1.0")
	resp, err := e.client.Do(req)
	if err != nil {
		return
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20)) // cap 1 MiB
	if e.ctx.Err() != nil {
		return
	}
	statusCode := resp.StatusCode
	bodyLen := int64(len(body))
	title := extractTitle(body)
	_, _ = e.as.UpsertHTTPService(db.UpsertHTTPServiceReq{
		URL:           rawURL,
		StatusCode:    &statusCode,
		ContentLength: &bodyLen,
		PageTitle:     title,
		TaskID:        taskID,
	})
}

func extractTitle(body []byte) string {
	m := reTitle.FindSubmatch(body)
	if m == nil {
		return ""
	}
	return strings.TrimSpace(html.UnescapeString(string(m[1])))
}

func hostOf(rawURL string) string {
	u, err := url.Parse(rawURL)
	if err != nil {
		return ""
	}
	return u.Hostname()
}

func isBlank(v any) bool {
	switch x := v.(type) {
	case nil:
		return true
	case string:
		return x == ""
	case float64:
		return x == 0
	case int:
		return x == 0
	}
	return false
}

func uniq(in []string) []string {
	seen := map[string]struct{}{}
	out := in[:0]
	for _, s := range in {
		if _, ok := seen[s]; ok {
			continue
		}
		seen[s] = struct{}{}
		out = append(out, s)
	}
	return out
}
