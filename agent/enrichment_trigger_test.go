package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/Alexander4731/Vestrail/enrich"
	"github.com/Autumn-27/norma/llm"
)

type enrichmentRecorder struct {
	mu             sync.Mutex
	domains, sites []string
}

func (r *enrichmentRecorder) ResolveDomain(_ int64, host string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.domains = append(r.domains, host)
}
func (r *enrichmentRecorder) ProbeSite(_ int64, rawURL string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.sites = append(r.sites, rawURL)
}

func TestInsertAssetsEnrichmentExplicitTargets(t *testing.T) {
	d := testDB(t)
	defer d.Close()
	ts := NewToolSet(nil, "")
	ts.SetAssetStore(d.Assets(), d.Companies())
	trigger := &enrichmentRecorder{}
	ts.SetEnrich(trigger)
	defer d.Exec(`DELETE FROM assets WHERE root_domain='enrich-wire.invalid' OR ip='192.0.2.231'`)
	out := callInsertAssets(t, ts, map[string]any{"assets": []any{
		map[string]any{"type": "root_domain", "domain": "enrich-wire.invalid"},
		map[string]any{"type": "subdomain", "domain": "a.enrich-wire.invalid", "record_type": "A", "record_value": []string{"192.0.2.231"}},
		map[string]any{"type": "service", "url": "http://a.enrich-wire.invalid:8080"},
		map[string]any{"type": "endpoint", "url": "http://a.enrich-wire.invalid:8080/api", "method": "GET"},
		map[string]any{"type": "ip", "ip": "192.0.2.231"},
		map[string]any{"type": "service", "domain": "a.enrich-wire.invalid", "service_name": "ssh", "port": 22},
		map[string]any{"type": "unknown"},
	}})
	if results, _ := out["results"].([]any); len(results) != 6 {
		t.Fatalf("unexpected insertion result: %v", out)
	}
	if len(trigger.domains) != 2 || len(trigger.sites) != 1 {
		t.Fatalf("explicit triggers domains=%v sites=%v; want 2 DNS, 1 HTTP, no derived/endpoint/IP/failed targets", trigger.domains, trigger.sites)
	}
}

func TestInsertAssetsEnrichmentBlockedNeverTriggers(t *testing.T) {
	d := testDB(t)
	defer d.Close()
	rule, err := d.CreateAssetInterceptRule("exact_domain", "blocked-enrich-wire.invalid", "fixture", true)
	if err != nil {
		t.Fatal(err)
	}
	defer d.DeleteAssetInterceptRule(rule.ID)
	ts := NewToolSet(nil, "")
	ts.SetAssetStore(d.Assets(), d.Companies())
	trigger := &enrichmentRecorder{}
	ts.SetEnrich(trigger)
	out := callInsertAssets(t, ts, map[string]any{"assets": []any{map[string]any{"type": "subdomain", "domain": "blocked-enrich-wire.invalid"}, map[string]any{"type": "service", "url": "http://blocked-enrich-wire.invalid"}}})
	if errors, _ := out["errors"].([]any); len(errors) != 2 {
		t.Fatalf("blocked result: %v", out)
	}
	if len(trigger.domains) != 0 || len(trigger.sites) != 0 {
		t.Fatalf("blocked targets triggered: %+v", trigger)
	}
}

func TestInsertAssetsProductionHTTPEnrichment(t *testing.T) {
	d := testDB(t)
	defer d.Close()
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, "<title>Agent auto-completion</title>") }))
	defer target.Close()
	defer d.Assets().DeleteByHost("127.0.0.1")
	engine := enrich.New(d.Assets(), nil, 1)
	defer engine.Close()
	ts := NewToolSet(nil, "")
	ts.SetAssetStore(d.Assets(), d.Companies())
	ts.SetEnrich(engine)
	out := callInsertAssets(t, ts, map[string]any{"assets": []any{map[string]any{"type": "service", "url": target.URL}}})
	results, _ := out["results"].([]any)
	if len(results) != 1 {
		t.Fatalf("insert result: %v", out)
	}
	id := int64(results[0].(map[string]any)["id"].(float64))
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		assets, _ := d.Assets().GetByIDs([]int64{id})
		if len(assets) == 1 && assets[0].PageTitle == "Agent auto-completion" {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("agent insert_assets did not trigger production HTTP enrichment")
}

func TestMainAgentEnrichmentProductionTrigger(t *testing.T) {
	d, store, taskID := waveGraph(t)
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, "<title>Main agent completion</title>") }))
	defer target.Close()
	defer d.Assets().DeleteByHost("127.0.0.1")
	engine := enrich.New(d.Assets(), nil, 1)
	defer engine.Close()
	raw, _ := json.Marshal(map[string]any{"assets": []any{map[string]any{"type": "service", "url": target.URL}}})
	provider := &waveProvider{run: func(_ llm.CompletionRequest, call int) []llm.StreamEvent {
		if call == 1 {
			return []llm.StreamEvent{{Type: llm.SEMessageStart}, {Type: llm.SEToolUseStart, ToolID: "main-enrich", ToolName: "insert_assets"}, {Type: llm.SEToolInputJSON, Text: string(raw)}, {Type: llm.SEMessageDelta, StopReason: "tool_use"}}
		}
		return []llm.StreamEvent{{Type: llm.SEMessageStart}, {Type: llm.SETextDelta, Text: "fixture recorded"}, {Type: llm.SEMessageDelta, StopReason: "end_turn"}}
	}}
	main := NewMainAgent(provider, "fixture", t.TempDir(), nil, 200000, 3)
	if _, err := main.Chat(context.Background(), taskID, 0, d.Assets(), store, "local fixture", "record fixture service", nil, nil, nil, nil, nil, engine); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		assets, _ := d.Assets().QueryByTask(taskID, "service", 10, 0)
		for _, a := range assets {
			if a.URL == target.URL && a.PageTitle == "Main agent completion" {
				return
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("main-agent Chat did not trigger task-attributed HTTP enrichment")
}
