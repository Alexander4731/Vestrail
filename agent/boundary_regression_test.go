package agent

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/Alexander4731/Vestrail/db"
	actool "github.com/Autumn-27/norma/tool"
)

func TestBoundaryRegressionOASTCaseInsensitiveCallback(t *testing.T) {
	fixture, setToken := interactshFixture(t)
	defer fixture.Close()
	previous := OASTConfigResolver
	defer func() { OASTConfigResolver = previous }()
	OASTConfigResolver = func() OASTConfig { return OASTConfig{Enabled: true, ServerURL: fixture.URL} }
	ts := NewToolSet(nil, "worker")
	ts.SetTaskID(99)
	ts.artifactDir = t.TempDir()
	result, err := ts.oastGenerateTool().Call(t.Context(), json.RawMessage(`{"label":"case-fixture"}`), nil)
	if err != nil || result.IsError {
		t.Fatalf("generate: %v %s", err, result.Flatten())
	}
	var output struct {
		Token string `json:"token"`
	}
	if err := json.Unmarshal([]byte(result.Flatten()), &output); err != nil {
		t.Fatal(err)
	}
	setToken(strings.ToUpper(output.Token))
	result, err = ts.oastPollTool().Call(t.Context(), json.RawMessage(fmt.Sprintf(`{"token":%q}`, output.Token)), nil)
	if err != nil || result.IsError || !strings.Contains(result.Flatten(), "10.0.0.5") {
		t.Fatalf("upper-case callback lost: %v %s", err, result.Flatten())
	}
}

func TestBoundaryRegressionHTTPGateReadFailureMustStopRequests(t *testing.T) {
	d, store, taskID := waveGraph(t)
	ts := NewToolSet(store, "worker")
	ts.SetAssetStore(d.Assets(), d.Assets().Companies())
	ts.taskID = taskID
	var hits atomic.Int32
	fixture := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Write([]byte("local fixture"))
	}))
	defer fixture.Close()
	rule, err := d.CreateAssetInterceptRule("exact_ip", "127.0.0.1", "review fixture", true)
	if err != nil {
		t.Fatal(err)
	}
	if err := ts.checkTargetURLAllowed(t.Context(), fixture.URL); err == nil {
		t.Fatal("fixture rule did not block before DB outage")
	}
	// The disconnected store must fail closed even after the fixture rule is
	// removed, so no state leaks into subsequent tests using the same database.
	if err := d.DeleteAssetInterceptRule(rule.ID); err != nil {
		t.Fatal(err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	input, _ := json.Marshal(map[string]any{"mode": "boolean_pair", "url_a": fixture.URL + "/a", "url_b": fixture.URL + "/b"})
	result, err := ts.httpDiffVerifyTool(nil).Call(t.Context(), input, &actool.ToolContext{})
	if hits.Load() != 0 {
		t.Fatalf("rule lookup failure allowed %d HTTP requests; error=%v result=%s", hits.Load(), err, result.Flatten())
	}
}

func TestBoundaryRegressionHTTPGateCIDRMustCoverResolvedHost(t *testing.T) {
	d, store, taskID := waveGraph(t)
	ts := NewToolSet(store, "worker")
	ts.SetAssetStore(d.Assets(), d.Assets().Companies())
	ts.taskID = taskID
	rule, err := d.CreateAssetInterceptRule("cidr", "127.0.0.0/8", "review fixture", true)
	if err != nil {
		t.Fatal(err)
	}
	defer d.DeleteAssetInterceptRule(rule.ID)
	var hits atomic.Int32
	fixture := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Write([]byte("local fixture"))
	}))
	defer fixture.Close()
	if err := ts.checkTargetURLAllowed(t.Context(), fixture.URL); err == nil {
		t.Fatal("literal IP did not match fixture CIDR")
	}
	hostnameURL := strings.Replace(fixture.URL, "127.0.0.1", "localhost", 1)
	input, _ := json.Marshal(map[string]any{"mode": "boolean_pair", "url_a": hostnameURL + "/a", "url_b": hostnameURL + "/b"})
	result, err := ts.httpDiffVerifyTool(nil).Call(t.Context(), input, &actool.ToolContext{})
	if hits.Load() != 0 {
		t.Fatalf("hostname pointing at blocked CIDR allowed %d HTTP requests; error=%v result=%s", hits.Load(), err, result.Flatten())
	}
}

func TestBoundaryRegressionPlaybookSSRFIncludesVerifiedSSRF(t *testing.T) {
	d, store, taskID := waveGraph(t)
	id, err := d.AddFinding(taskID, 0, "ssrf", "fixture", "low", "local fixture", "fixture evidence", "test", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer d.DeleteFinding(id)
	attempt, _, err := d.BeginVerification(t.Context(), id, 0, "review-fixture", "controlled_marker", "test", json.RawMessage(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	if err := d.FinishVerification(t.Context(), attempt.ID, db.VerificationDecision{Outcome: "supported", Assurance: "semantic_verified", Reason: "local fixture"}); err != nil {
		t.Fatal(err)
	}
	all, err := store.VerifiedMethods(t.Context(), "")
	if err != nil || len(all) != 1 {
		t.Fatalf("invalid fixture: methods=%+v error=%v", all, err)
	}
	ts := NewToolSet(store, "worker")
	result, err := ts.tacticalPlaybookTool().Call(t.Context(), json.RawMessage(`{"category":"ssrf_oast","include_verified":true}`), &actool.ToolContext{})
	if err != nil || result.IsError {
		t.Fatalf("tool error: %v %s", err, result.Flatten())
	}
	var output struct {
		Methods []db.VerifiedMethod `json:"verified_methods"`
	}
	if err := json.Unmarshal([]byte(result.Flatten()), &output); err != nil {
		t.Fatal(err)
	}
	if len(output.Methods) != 1 {
		t.Fatalf("verified SSRF record disappeared under ssrf_oast filter: %s", result.Flatten())
	}
}

func TestPlaybookCategoryMappingIncludesAliasesAndExcludesOtherClasses(t *testing.T) {
	d, store, taskID := waveGraph(t)
	for _, category := range []string{"IDOR", "SQL Injection", "ssrf", "authentication", "not_ssrf", "xss"} {
		id, err := d.AddFinding(taskID, 0, category, "fixture", "low", "local fixture", "fixture evidence", "test", nil)
		if err != nil {
			t.Fatal(err)
		}
		defer d.DeleteFinding(id)
		attempt, _, err := d.BeginVerification(t.Context(), id, 0, "mapping-fixture", "controlled_marker", "test", json.RawMessage(`{}`))
		if err != nil {
			t.Fatal(err)
		}
		if err := d.FinishVerification(t.Context(), attempt.ID, db.VerificationDecision{Outcome: "supported", Assurance: "semantic_verified", Reason: "local fixture"}); err != nil {
			t.Fatal(err)
		}
	}
	for category, expected := range map[string]string{"access_control": "IDOR", "injection_diff": "SQL Injection", "ssrf_oast": "ssrf", "auth_session": "authentication"} {
		input, _ := json.Marshal(map[string]any{"category": category, "include_verified": true})
		result, err := NewToolSet(store, "worker").tacticalPlaybookTool().Call(t.Context(), input, nil)
		if err != nil || result.IsError {
			t.Fatalf("playbook: %v %s", err, result.Flatten())
		}
		var output struct {
			Methods []db.VerifiedMethod `json:"verified_methods"`
		}
		if err := json.Unmarshal([]byte(result.Flatten()), &output); err != nil {
			t.Fatal(err)
		}
		if len(output.Methods) != 1 || output.Methods[0].Category != expected {
			t.Fatalf("%s: %+v", category, output.Methods)
		}
	}
}
