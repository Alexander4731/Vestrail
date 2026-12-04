package server

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"github.com/Alexander4731/Vestrail/agent"
	"github.com/Alexander4731/Vestrail/enrich"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync/atomic"
	"testing"
	"time"
)

func TestAssetAPIEnrichmentWiring(t *testing.T) {
	d := openEnrichmentShutdownDB(t)
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, "<title>API auto-completion</title>") }))
	defer target.Close()
	defer d.Assets().DeleteByHost("127.0.0.1")
	manager := &Manager{pg: d, assets: d.Assets()}
	manager.enrich = enrich.New(manager.assets, nil, 1)
	defer manager.enrich.Close()
	server := &Server{m: manager}
	body, _ := json.Marshal(map[string]any{"assets": []any{map[string]any{"type": "service", "url": target.URL}}})
	recorder := httptest.NewRecorder()
	server.insertAssets(recorder, httptest.NewRequest(http.MethodPost, "/api/assets", bytes.NewReader(body)))
	if recorder.Code != 200 {
		t.Fatalf("API status=%d body=%s", recorder.Code, recorder.Body.String())
	}
	var response struct {
		Results []struct {
			ID int64 `json:"id"`
		} `json:"results"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
		t.Fatal(err)
	}
	if len(response.Results) != 1 {
		t.Fatalf("missing insertion: %s", recorder.Body.String())
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		assets, _ := d.Assets().GetByIDs([]int64{response.Results[0].ID})
		if len(assets) == 1 && assets[0].PageTitle == "API auto-completion" {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("HTTP service inserted through API never received automatic probe metadata")
}

func TestDomainRegistryEnrichmentWiring(t *testing.T) {
	d := openEnrichmentShutdownDB(t)
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, "<title>Auto registry completion</title>") }))
	defer target.Close()
	defer d.Assets().DeleteByHost("127.0.0.1")
	engine := enrich.New(d.Assets(), nil, 1)
	defer engine.Close()
	registry := buildDomainReg(d.Assets(), engine)
	raw, _ := json.Marshal(map[string]any{"assets": []any{map[string]any{"type": "service", "url": target.URL}}})
	result, err := registry["insert_assets"].Call(context.Background(), raw, nil)
	if err != nil {
		t.Fatal(err)
	}
	var response struct {
		Results []struct {
			ID int64 `json:"id"`
		} `json:"results"`
	}
	if err := json.Unmarshal([]byte(result.Flatten()), &response); err != nil {
		t.Fatal(err)
	}
	if len(response.Results) != 1 {
		t.Fatalf("insert result: %s", result.Flatten())
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		assets, _ := d.Assets().GetByIDs([]int64{response.Results[0].ID})
		if len(assets) == 1 && assets[0].PageTitle == "Auto registry completion" {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("Auto/custom injected insert_assets did not trigger enrichment")
}

func TestInjectedPlannerAssetsKeepTaskGateAndAttribution(t *testing.T) {
	d := openEnrichmentShutdownDB(t)
	task, err := d.CreateTask("planner enrichment fixture", "local fixture", nil, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer d.DeleteTask(task.ID)
	var requests atomic.Int32
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		fmt.Fprint(w, "<title>Scoped planner completion</title>")
	}))
	defer target.Close()
	defer d.Assets().DeleteByHost("127.0.0.1")
	engine := enrich.New(d.Assets(), nil, 1)
	defer engine.Close()
	oldResolve := agent.ToolResolve
	defer func() { agent.ToolResolve = oldResolve }()
	wireTools(d, buildDomainReg(d.Assets(), engine))
	row, err := d.GetTool("insert_assets")
	if err != nil || row == nil {
		t.Fatalf("tool row: %v", err)
	}
	defer d.Exec(`UPDATE tools SET agents=$1::jsonb, enabled=$2 WHERE key='insert_assets'`, string(mustJSON(row.Agents)), row.Enabled)
	if _, err := d.Exec(`UPDATE tools SET agents='["planner"]'::jsonb, enabled=true WHERE key='insert_assets'`); err != nil {
		t.Fatal(err)
	}
	rule, err := d.Assets().CreateTaskInterceptRule(task.ID, "allow", "exact_domain", "not-local.invalid", "fixture", true)
	if err != nil {
		t.Fatal(err)
	}
	ctx := agent.WithRunInfo(context.Background(), agent.RunInfo{TaskID: task.ID, ExplorationID: task.ExplorationID})
	injected := names(agent.ToolResolve(ctx, "planner", nil))["insert_assets"]
	if injected == nil {
		t.Fatal("planner insert_assets was not injected")
	}
	raw, _ := json.Marshal(map[string]any{"task_id": 99999999, "assets": []any{map[string]any{"type": "service", "url": target.URL}}})
	result, err := injected.Call(ctx, raw, nil)
	if err != nil {
		t.Fatal(err)
	}
	var denied struct {
		Errors []any `json:"errors"`
	}
	if err := json.Unmarshal([]byte(result.Flatten()), &denied); err != nil {
		t.Fatal(err)
	}
	if len(denied.Errors) != 1 || requests.Load() != 0 {
		t.Fatalf("injected tool bypassed task gate: %s requests=%d", result.Flatten(), requests.Load())
	}
	if _, err := d.Exec(`DELETE FROM task_intercept_rules WHERE id=$1`, rule.ID); err != nil {
		t.Fatal(err)
	}
	result, err = injected.Call(ctx, raw, nil)
	if err != nil {
		t.Fatal(err)
	}
	var allowed struct {
		Results []struct {
			ID int64 `json:"id"`
		} `json:"results"`
	}
	if err := json.Unmarshal([]byte(result.Flatten()), &allowed); err != nil {
		t.Fatal(err)
	}
	if len(allowed.Results) != 1 {
		t.Fatalf("scoped insertion missing: %s", result.Flatten())
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		assets, _ := d.Assets().GetByIDs([]int64{allowed.Results[0].ID})
		if len(assets) == 1 && assets[0].PageTitle == "Scoped planner completion" {
			if !slices.Contains(assets[0].TaskIDs, task.ID) || slices.Contains(assets[0].TaskIDs, int64(99999999)) {
				t.Fatalf("injected task attribution lost: %+v", assets[0])
			}
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("task-context injected tool did not complete HTTP metadata")
}
