package enrich

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Alexander4731/Vestrail/db"
	"github.com/miekg/dns"
	"github.com/projectdiscovery/dnsx/libs/dnsx"
)

func enrichmentDB(t *testing.T) *db.DB {
	t.Helper()
	dsn, _, err := db.DSN()
	if err != nil {
		t.Skipf("integration DB: %v", err)
	}
	d, err := db.Open(dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { d.Close() })
	return d
}
func eventuallyEnriched(t *testing.T, check func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if check() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("local enrichment did not finish within 5s")
}
func canonicalTrigger(t *testing.T, e *Engine) interface{ EnrichAsset(int64, int64) } {
	t.Helper()
	trigger, ok := any(e).(interface{ EnrichAsset(int64, int64) })
	if !ok {
		t.Fatal("production canonical enrichment trigger is not connected")
	}
	return trigger
}
func TestEnrichmentCanonicalHTTPAndGate(t *testing.T) {
	d := enrichmentDB(t)
	var hits atomic.Int32
	var redirects atomic.Int32
	destination := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { redirects.Add(1) }))
	defer destination.Close()
	site := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		if r.URL.Path == "/redirect" {
			http.Redirect(w, r, destination.URL, 302)
			return
		}
		fmt.Fprint(w, "<title>Local &amp; Complete</title>body")
	}))
	defer site.Close()
	id, err := d.Assets().UpsertHTTPService(db.UpsertHTTPServiceReq{URL: site.URL})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { d.Assets().DeleteByHost("127.0.0.1") })
	e := New(d.Assets(), nil, 8)
	defer e.Close()
	trigger := canonicalTrigger(t, e)
	var callers sync.WaitGroup
	for range 64 {
		callers.Add(1)
		go func() { defer callers.Done(); trigger.EnrichAsset(0, id) }()
	}
	callers.Wait()
	eventuallyEnriched(t, func() bool {
		assets, err := d.Assets().GetByIDs([]int64{id})
		return err == nil && len(assets) == 1 && assets[0].PageTitle == "Local & Complete" && assets[0].StatusCode != nil && *assets[0].StatusCode == 200
	})
	if hits.Load() != 1 {
		t.Fatalf("duplicate HTTP probes=%d", hits.Load())
	}
	redirectID, err := d.Assets().UpsertHTTPService(db.UpsertHTTPServiceReq{URL: site.URL + "/redirect"})
	if err != nil {
		t.Fatal(err)
	}
	trigger.EnrichAsset(0, redirectID)
	eventuallyEnriched(t, func() bool {
		assets, _ := d.Assets().GetByIDs([]int64{redirectID})
		return len(assets) == 1 && assets[0].StatusCode != nil && *assets[0].StatusCode == 302
	})
	if redirects.Load() != 0 {
		t.Fatal("redirect expanded target")
	}
	blockedID, err := d.Assets().UpsertHTTPService(db.UpsertHTTPServiceReq{URL: site.URL + "/blocked"})
	if err != nil {
		t.Fatal(err)
	}
	rule, err := d.CreateAssetInterceptRule("exact_url", site.URL+"/blocked", "fixture", true)
	if err != nil {
		t.Fatal(err)
	}
	defer d.DeleteAssetInterceptRule(rule.ID)
	if e.allowed(job{kind: jobHTTP, id: blockedID, arg: site.URL + "/blocked", gated: true}) {
		t.Fatal("global block rule did not deny canonical HTTP target")
	}
	trigger.EnrichAsset(0, blockedID)
	endpointID, err := d.Assets().UpsertEndpoint(db.UpsertEndpointReq{URL: site.URL + "/endpoint", Method: "POST"})
	if err != nil {
		t.Fatal(err)
	}
	trigger.EnrichAsset(0, endpointID)
	trigger.EnrichAsset(0, 999999999)
	e.Close()
	if hits.Load() != 2 {
		t.Fatalf("blocked, missing or endpoint target requested: hits=%d", hits.Load())
	}
	trigger.EnrichAsset(0, id)
	if hits.Load() != 2 {
		t.Fatal("closed engine sent request")
	}
}

func TestEnrichmentLocalDNSAndNoRecursiveProbes(t *testing.T) {
	d := enrichmentDB(t)
	task, err := d.CreateTask("DNS enrichment fixture", "local DNS fixture", nil, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		d.Exec(`DELETE FROM tasks WHERE id=$1`, task.ID)
		d.Exec(`DELETE FROM explorations WHERE id=$1`, task.ExplorationID)
	}()
	var questions atomic.Int32
	packet, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := &dns.Server{PacketConn: packet, Handler: dns.HandlerFunc(func(w dns.ResponseWriter, r *dns.Msg) {
		questions.Add(1)
		m := new(dns.Msg)
		m.SetReply(r)
		for _, q := range r.Question {
			switch q.Qtype {
			case dns.TypeA:
				m.Answer = append(m.Answer, &dns.A{Hdr: dns.RR_Header{Name: q.Name, Rrtype: dns.TypeA, Class: dns.ClassINET, Ttl: 60}, A: net.ParseIP("192.0.2.232")})
			case dns.TypeAAAA:
				m.Answer = append(m.Answer, &dns.AAAA{Hdr: dns.RR_Header{Name: q.Name, Rrtype: dns.TypeAAAA, Class: dns.ClassINET, Ttl: 60}, AAAA: net.ParseIP("2001:db8::232")})
			}
		}
		w.WriteMsg(m)
	})}
	go server.ActivateAndServe()
	defer server.Shutdown()
	resolver, err := dnsx.New(dnsx.Options{BaseResolvers: []string{packet.LocalAddr().String()}, MaxRetries: 1, QuestionTypes: []uint16{dns.TypeA, dns.TypeAAAA, dns.TypeCNAME}, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	e := &Engine{as: d.Assets(), resolv: resolver, client: buildClient(nil), jobs: make(chan job, queueSize), closed: make(chan struct{}), done: make(chan struct{}), ctx: ctx, cancel: cancel}
	e.workers.Add(4)
	for range 4 {
		go e.worker()
	}
	defer e.Close()
	host := "local-dns-enrich.invalid"
	id, err := d.Assets().UpsertRootDomain(db.UpsertRootDomainReq{Domain: host, TaskID: task.ID})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Exec(`DELETE FROM assets WHERE domain=$1 OR root_domain=$1 OR ip IN ('192.0.2.232','2001:db8::232')`, host)
	trigger := canonicalTrigger(t, e)
	for range 64 {
		trigger.EnrichAsset(task.ID, id)
	}
	eventuallyEnriched(t, func() bool {
		var count int
		d.QueryRow(`SELECT count(*) FROM assets WHERE type='ip' AND ip IN ('192.0.2.232','2001:db8::232')`).Scan(&count)
		var values string
		d.QueryRow(`SELECT string_agg(record_value::text, ',') FROM assets WHERE type='subdomain' AND domain=$1`, host).Scan(&values)
		return count == 2 && strings.Contains(values, "192.0.2.232") && strings.Contains(values, "2001:db8::232")
	})
	e.Close()
	if n := questions.Load(); n != 3 {
		t.Fatalf("DNS queries=%d, want only A/AAAA/CNAME once without recursively probing derived assets", n)
	}
	var values string
	d.QueryRow(`SELECT string_agg(record_value::text, ',') FROM assets WHERE type='subdomain' AND domain=$1`, host).Scan(&values)
	if !strings.Contains(values, "192.0.2.232") || !strings.Contains(values, "2001:db8::232") {
		t.Fatalf("DNS values missing: %s", values)
	}
	var attributed int
	if err := d.QueryRow(`SELECT count(*) FROM assets WHERE (type='ip' AND ip IN ('192.0.2.232','2001:db8::232') OR type='subdomain' AND domain=$1) AND $2=ANY(task_ids)`, host, task.ID).Scan(&attributed); err != nil || attributed != 4 {
		t.Fatalf("DNS-derived task attribution count=%d, want 4; error=%v", attributed, err)
	}
}

func TestEnrichmentTaskGateAndProxy(t *testing.T) {
	d := enrichmentDB(t)
	task, err := d.CreateTask("enrichment fixture", "local fixture", nil, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		d.Exec(`DELETE FROM tasks WHERE id=$1`, task.ID)
		d.Exec(`DELETE FROM explorations WHERE id=$1`, task.ExplorationID)
	}()
	var proxyHits atomic.Int32
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		proxyHits.Add(1)
		if r.URL.Host != "proxy-enrich.invalid" || r.Header.Get("User-Agent") != "vestrail-enrich/1.0" {
			t.Errorf("unexpected proxy request: %s %v", r.URL, r.Header)
		}
		fmt.Fprint(w, "<title>Via recorder</title>")
	}))
	defer proxy.Close()
	id, err := d.Assets().UpsertHTTPService(db.UpsertHTTPServiceReq{URL: "http://proxy-enrich.invalid", TaskID: task.ID})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Assets().DeleteByHost("proxy-enrich.invalid")
	e := New(d.Assets(), func() string { return proxy.URL }, 1)
	defer e.Close()
	trigger := canonicalTrigger(t, e)
	trigger.EnrichAsset(task.ID, id)
	eventuallyEnriched(t, func() bool {
		assets, _ := d.Assets().GetByIDs([]int64{id})
		return len(assets) == 1 && assets[0].PageTitle == "Via recorder"
	})
	rule, err := d.Assets().CreateTaskInterceptRule(task.ID, "allow", "exact_domain", "different-enrich.invalid", "fixture", true)
	if err != nil {
		t.Fatal(err)
	}
	blockedID, err := d.Assets().UpsertHTTPService(db.UpsertHTTPServiceReq{URL: "http://proxy-enrich.invalid/denied", TaskID: task.ID})
	if err != nil {
		t.Fatal(err)
	}
	if e.allowed(job{kind: jobHTTP, id: blockedID, arg: "http://proxy-enrich.invalid/denied", taskID: task.ID, gated: true}) {
		t.Fatal("task allowlist did not deny unmatched target")
	}
	trigger.EnrichAsset(task.ID, blockedID)
	e.Close()
	if proxyHits.Load() != 1 {
		t.Fatalf("task-denied request reached proxy: %d", proxyHits.Load())
	}
	if _, err := d.Exec(`DELETE FROM task_intercept_rules WHERE id=$1`, rule.ID); err != nil {
		t.Fatal(err)
	}
}
