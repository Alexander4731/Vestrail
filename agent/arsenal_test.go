package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestSessionVaultAndAuthMatrixReplay(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		auth := r.Header.Get("Authorization")
		switch auth {
		case "Bearer admin-tok", "Bearer user-b-tok":
			// Intentional BAC flaw: user_b gets exact same admin JSON schema & data!
			_, _ = w.Write([]byte(`{"code":0,"data":{"tenant_id":1,"secret_plan":"enterprise","billing_email":"ceo@example.com"}}`))
		default:
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error":"unauthorized"}`))
		}
	}))
	defer srv.Close()

	ts := NewToolSet(nil, "worker")
	ts.SetTaskID(77)
	ts.artifactDir = t.TempDir()

	recTool := ts.recordCredentialTool()
	if res, err := recTool.Call(context.Background(), json.RawMessage(`{"role":"admin","headers":{"Authorization":"Bearer admin-tok"}}`), nil); err != nil || res.IsError {
		t.Fatalf("record admin credential failed: %v %+v", err, res)
	}
	if res, err := recTool.Call(context.Background(), json.RawMessage(`{"role":"user_b","headers":{"Authorization":"Bearer user-b-tok"}}`), nil); err != nil || res.IsError {
		t.Fatalf("record user_b credential failed: %v %+v", err, res)
	}

	replayTool := ts.authMatrixReplayTool(nil)
	reqBody := fmt.Sprintf(`{"url":%q,"baseline_role":"admin","compare_roles":["user_b","anonymous"]}`, srv.URL+"/api/admin/billing")
	res, err := replayTool.Call(context.Background(), json.RawMessage(reqBody), nil)
	if err != nil || res.IsError {
		t.Fatalf("auth_matrix_replay failed: %v %s", err, res.Flatten())
	}
	var out struct {
		Comparisons []struct {
			Role                 string `json:"role"`
			Status               int    `json:"status"`
			AccessControlSuspect bool   `json:"access_control_suspect"`
		} `json:"comparisons"`
	}
	if err := json.Unmarshal([]byte(res.Flatten()), &out); err != nil {
		t.Fatalf("unmarshal replay result: %v (%s)", err, res.Flatten())
	}
	if len(out.Comparisons) != 2 || !out.Comparisons[0].AccessControlSuspect || out.Comparisons[1].AccessControlSuspect {
		t.Fatalf("expected user_b suspect=true and anonymous suspect=false, got %+v", out.Comparisons)
	}
}

func TestHTTPDiffVerifyBooleanNoiseMaskingAndTimeLadderR2(t *testing.T) {
	var seq atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := seq.Add(1)
		// Dynamic timestamp/UUID noise on every response!
		dyn := fmt.Sprintf("2026-11-28T12:00:%02dZ 550e8400-e29b-41d4-a716-4466554400%02d", n%60, n%99)
		switch r.URL.Query().Get("cond") {
		case "true":
			_, _ = w.Write([]byte("header " + dyn + " account_record_found profile_active dashboard_items_list"))
		case "false":
			_, _ = w.Write([]byte("header " + dyn + " empty_result"))
		}
		if d := r.URL.Query().Get("delay_ms"); d != "" {
			var ms int
			_, _ = fmt.Sscanf(d, "%d", &ms)
			time.Sleep(time.Duration(ms) * time.Millisecond)
			_, _ = w.Write([]byte("ok"))
		}
	}))
	defer srv.Close()

	ts := NewToolSet(nil, "worker")
	diffTool := ts.httpDiffVerifyTool(nil)

	// 1. Boolean pair with dynamic UUID/timestamp noise must still detect stable structural divergence.
	boolReq := fmt.Sprintf(`{"mode":"boolean_pair","url_a":%q,"url_b":%q}`, srv.URL+"?cond=true", srv.URL+"?cond=false")
	res, err := diffTool.Call(context.Background(), json.RawMessage(boolReq), nil)
	if err != nil || res.IsError {
		t.Fatalf("boolean_pair failed: %v %s", err, res.Flatten())
	}
	if !strings.Contains(res.Flatten(), `"baseline_noise_stable":true`) || !strings.Contains(res.Flatten(), `"repeatable_difference":true`) {
		t.Fatalf("expected noise-masked boolean_pair to report stable & distinct: %s", res.Flatten())
	}

	// 2. Linear regression R² helper check.
	slope, r2 := linearRegressionR2([]float64{0, 1, 2, 3}, []float64{15, 1020, 2010, 3025})
	if slope < 990 || r2 < 0.99 {
		t.Fatalf("expected high linear slope & R², got slope=%.1f r2=%.4f", slope, r2)
	}
}

func TestOASTToggleAndCustomServerPoll(t *testing.T) {
	oastSrv, setToken := interactshFixture(t)
	defer oastSrv.Close()

	prev := OASTConfigResolver
	defer func() { OASTConfigResolver = prev }()

	OASTConfigResolver = func() OASTConfig { return OASTConfig{Enabled: false} }
	ts := NewToolSet(nil, "worker")
	ts.SetTaskID(9)
	ts.artifactDir = t.TempDir()
	genTool := ts.oastGenerateTool()
	if res, _ := genTool.Call(context.Background(), json.RawMessage(`{"label":"ssrf"}`), nil); !res.IsError {
		t.Fatal("expected error when oast_enabled=false")
	}

	OASTConfigResolver = func() OASTConfig { return OASTConfig{Enabled: true, ServerURL: oastSrv.URL} }
	res, err := genTool.Call(context.Background(), json.RawMessage(`{"label":"ssrf"}`), nil)
	if err != nil || res.IsError {
		t.Fatalf("oast_generate failed: %v %s", err, res.Flatten())
	}
	var genOut struct {
		Token string `json:"token"`
	}
	_ = json.Unmarshal([]byte(res.Flatten()), &genOut)
	if genOut.Token == "" {
		t.Fatalf("missing token in %s", res.Flatten())
	}
	setToken(genOut.Token)
	pollRes, err := ts.oastPollTool().Call(context.Background(), json.RawMessage(fmt.Sprintf(`{"token":%q}`, genOut.Token)), nil)
	if err != nil || pollRes.IsError || !strings.Contains(pollRes.Flatten(), "10.0.0.5") {
		t.Fatalf("expected OAST interaction from custom server, got: %v %s", err, pollRes.Flatten())
	}
	// A fresh ToolSet resumes the encrypted registration and deduplicates polls.
	resumed := NewToolSet(nil, "worker")
	resumed.SetTaskID(9)
	resumed.artifactDir = ts.artifactDir
	_, err = resumed.oastPollTool().Call(context.Background(), json.RawMessage(fmt.Sprintf(`{"token":%q}`, genOut.Token)), nil)
	if err != nil {
		t.Fatal(err)
	}
	path, _ := resumed.oastStatePath()
	entries, err := readOASTEntries(path)
	if err != nil || len(entries) != 1 || len(entries[0].Interactions) != 1 {
		t.Fatalf("resume/dedup: %+v %v", entries, err)
	}
	other := NewToolSet(nil, "worker")
	other.SetTaskID(10)
	other.artifactDir = ts.artifactDir
	list, _ := other.oastPollTool().Call(context.Background(), json.RawMessage(`{}`), nil)
	if strings.Contains(list.Flatten(), genOut.Token) {
		t.Fatal("cross-task registration disclosure")
	}
	denied, _ := other.oastPollTool().Call(context.Background(), json.RawMessage(fmt.Sprintf(`{"token":%q}`, genOut.Token)), nil)
	if !denied.IsError {
		t.Fatal("cross-task poll accepted")
	}
}
