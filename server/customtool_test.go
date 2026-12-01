package server

import (
	"context"
	"database/sql"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Alexander4731/Vestrail/agent"
	"github.com/Alexander4731/Vestrail/db"
	actool "github.com/Autumn-27/norma/tool"
)

func TestRenderTemplateCommand(t *testing.T) {
	// command: string params shell-quoted; array → JSON (also quoted).
	got := renderTemplate("nmap -p {ports} {target}", map[string]any{
		"target": "10.0.0.1; rm -rf /", // injection attempt → must be single-quoted
		"ports":  []any{80.0, 443.0},
	}, shellQuote)
	if !strings.Contains(got, `'10.0.0.1; rm -rf /'`) {
		t.Fatalf("target not shell-quoted: %q", got)
	}
	if strings.Contains(got, "rm -rf /'") && !strings.Contains(got, `'10.0.0.1; rm -rf /'`) {
		t.Fatalf("possible injection leak: %q", got)
	}
	if strings.Contains(got, "{target}") || strings.Contains(got, "{ports}") {
		t.Fatalf("placeholders not replaced: %q", got)
	}
}

func TestRenderTemplateHTTP(t *testing.T) {
	// http: identity (no shell quoting) — raw substitution into url/body.
	got := renderTemplate("https://x/submit?flag={flag}", map[string]any{"flag": "CTF{abc}"}, identity)
	if got != "https://x/submit?flag=CTF{abc}" {
		t.Fatalf("http render: %q", got)
	}
}

func TestScalarStr(t *testing.T) {
	cases := []struct {
		v    any
		want string
		ok   bool
	}{
		{"hi", "hi", true},
		{true, "true", true},
		{float64(80), "80", true},   // integer-valued float → no decimal
		{float64(1.5), "1.5", true}, // real float
		{[]any{1, 2}, "", false},    // array → not scalar
		{map[string]any{}, "", false},
	}
	for _, c := range cases {
		got, ok := scalarStr(c.v)
		if ok != c.ok || (ok && got != c.want) {
			t.Fatalf("scalarStr(%v) = (%q,%v), want (%q,%v)", c.v, got, ok, c.want, c.ok)
		}
	}
}

func TestEnsureSchema(t *testing.T) {
	// empty → thin {args:string}
	m := ensureSchema(nil)
	props, _ := m["properties"].(map[string]any)
	if _, ok := props["args"]; !ok {
		t.Fatalf("empty schema should default to args: %v", m)
	}
	// non-empty → passthrough
	raw := json.RawMessage(`{"type":"object","properties":{"target":{"type":"string"}}}`)
	m2 := ensureSchema(raw)
	p2, _ := m2["properties"].(map[string]any)
	if _, ok := p2["target"]; !ok {
		t.Fatalf("non-empty schema should pass through: %v", m2)
	}
}

func TestShellQuote(t *testing.T) {
	name := "O'Connor"
	program, args := "bash", []string{"-c", "printf '%s' " + shellQuote(name)}
	if runtime.GOOS == "windows" {
		name += " and O’Connor"
		program = actool.ActiveWindowsShell()
		args = []string{"-NoProfile", "-NonInteractive", "-Command", "[Console]::OutputEncoding = [Text.Encoding]::UTF8; [Console]::Write(" + shellQuote(name) + ")"}
	}
	if _, err := exec.LookPath(program); err != nil {
		t.Skip("platform shell not available")
	}
	out, err := exec.CommandContext(t.Context(), program, args...).CombinedOutput()
	if err != nil || strings.TrimSpace(string(out)) != name {
		t.Fatalf("shell did not receive the literal value: output=%q, err=%v", out, err)
	}
}

// TestExecPython runs a real Python script end-to-end: it must read params from
// stdin JSON and the mirrored env var, then print — verifying the whole script
// param-passing path. Skips if no python3.
func TestExecPython(t *testing.T) {
	interp := detectPython()
	if interp == "" {
		t.Skip("Python unavailable")
	}
	t.Setenv("VESTRAIL_PG_DSN", "fixture-only")
	t.Setenv("ARTEX_JWT_KEY", "fixture-only")
	t.Setenv("GITHUB_TOKEN", "fixture-only")
	t.Setenv("UNLISTED_SERVICE_SECRET", "fixture-only")
	code := `import json,sys,os
a = json.load(sys.stdin)
print("stdin_target=" + a["target"])
print("env_target=" + os.environ.get("TOOL_TARGET",""))
print("port=" + str(a["port"]))
print("proxy=" + os.environ["HTTP_PROXY"])
assert all(name not in os.environ for name in (
    "VESTRAIL_PG_DSN", "ARTEX_JWT_KEY", "GITHUB_TOKEN", "UNLISTED_SERVICE_SECRET", "VESTRAIL_JWT_KEY"))
`
	out, err := execPython(context.Background(), interp, "test", code,
		map[string]any{"target": "example.com", "port": float64(8080)},
		t.TempDir(), []string{"HTTP_PROXY=http://127.0.0.1:9999", "VESTRAIL_JWT_KEY=fixture-only"}, 10*time.Second)
	if err != nil {
		t.Fatalf("execPython error: %v", err)
	}
	for _, want := range []string{"stdin_target=example.com", "env_target=example.com", "port=8080", "proxy=http://127.0.0.1:9999"} {
		if !strings.Contains(out, want) {
			t.Fatalf("output missing %q:\n%s", want, out)
		}
	}
}

func newCustomHTTPTestServer(t *testing.T) (*Server, *sql.DB) {
	t.Helper()
	conn, err := sql.Open("sqlite", filepath.Join(t.TempDir(), "asset-policy.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	if _, err := conn.Exec(`
CREATE TABLE asset_intercept_rules (
	id INTEGER PRIMARY KEY, enabled BOOLEAN NOT NULL DEFAULT TRUE, kind TEXT, pattern TEXT,
	note TEXT NOT NULL DEFAULT '', builtin BOOLEAN NOT NULL DEFAULT FALSE,
	created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP, updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE task_intercept_rules (
	id INTEGER PRIMARY KEY, task_id INTEGER, enabled BOOLEAN NOT NULL DEFAULT TRUE, action TEXT, kind TEXT, pattern TEXT,
	note TEXT NOT NULL DEFAULT '', created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
	updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);`); err != nil {
		t.Fatal(err)
	}
	return &Server{m: &Manager{assets: (&db.DB{DB: conn}).Assets()}}, conn
}

// TestRunHTTPTool functionally exercises the http executor against a local server:
// method/url/header/body templates are rendered from params, the request is sent,
// and the response status+body are returned.
func TestRunHTTPTool(t *testing.T) {
	var gotMethod, gotAuth, gotBody string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotMethod = r.Method
		gotAuth = r.Header.Get("Authorization")
		b, _ := io.ReadAll(r.Body)
		gotBody = string(b)
		w.WriteHeader(201)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()

	execRaw, _ := json.Marshal(map[string]any{
		"method":  "POST",
		"url":     srv.URL + "/submit?flag={flag}",
		"headers": map[string]string{"Authorization": "Bearer {token}"},
		"body":    `{"flag":"{flag}"}`,
	})
	server, _ := newCustomHTTPTestServer(t)
	res, err := server.runHTTPTool(context.Background(), execRaw,
		map[string]any{"flag": "CTF{x}", "token": "sekret"}, nil)
	if err != nil {
		t.Fatalf("runHTTPTool: %v", err)
	}
	if res.IsError || len(res.Content) == 0 {
		t.Fatalf("unexpected result: %+v", res)
	}
	var out struct {
		Status int    `json:"status"`
		Body   string `json:"body"`
	}
	_ = json.Unmarshal([]byte(res.Content[0].Text), &out)

	if gotMethod != "POST" {
		t.Fatalf("method: %q", gotMethod)
	}
	if gotAuth != "Bearer sekret" {
		t.Fatalf("header template not rendered: %q", gotAuth)
	}
	if gotBody != `{"flag":"CTF{x}"}` {
		t.Fatalf("body template not rendered: %q", gotBody)
	}
	if out.Status != 201 || !strings.Contains(out.Body, `"ok":true`) {
		t.Fatalf("response not captured: %+v", out)
	}
}

func TestHTTPToolStopsRedirectsAndChecksAssetPolicy(t *testing.T) {
	var requests atomic.Int64
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		http.Redirect(w, r, "/next", http.StatusFound)
	}))
	defer target.Close()
	server, conn := newCustomHTTPTestServer(t)
	body, err := json.Marshal(httpExec{URL: target.URL + "/first"})
	if err != nil {
		t.Fatal(err)
	}
	result, err := server.runHTTPTool(context.Background(), body, nil, nil)
	if err != nil || result.IsError || requests.Load() != 1 || !strings.Contains(result.Flatten(), `"status":302`) {
		t.Fatalf("redirect was followed or lost: requests=%d result=%s err=%v", requests.Load(), result.Flatten(), err)
	}
	if _, err := conn.Exec("INSERT INTO task_intercept_rules(task_id, action, kind, pattern) VALUES(42,'block','exact_url',?)", target.URL+"/first"); err != nil {
		t.Fatal(err)
	}
	ctx := agent.WithRunInfo(context.Background(), agent.RunInfo{TaskID: 42})
	result, err = server.runHTTPTool(ctx, body, nil, nil)
	if err != nil || !result.IsError || requests.Load() != 1 {
		t.Fatalf("task deny rule did not stop the request: requests=%d err=%v", requests.Load(), err)
	}
	if _, err := conn.Exec("INSERT INTO asset_intercept_rules(kind, pattern) VALUES('exact_ip','127.0.0.1')"); err != nil {
		t.Fatal(err)
	}
	result, err = server.runHTTPTool(context.Background(), body, nil, nil)
	if err != nil || !result.IsError || requests.Load() != 1 {
		t.Fatalf("global deny rule did not stop the request: requests=%d err=%v", requests.Load(), err)
	}
}

func TestDetectPython(t *testing.T) {
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skip("python3 unavailable")
	}
	if p := detectPython(); p == "" {
		t.Fatal("detectPython returned empty despite python3 on PATH")
	}
}

// The http tool must truncate an oversized response through norma's Capture, the
// same valve every other tool uses — a session with no OutputDir falls back to a
// head+tail cut, so a body far past the default cap comes back shortened.
func TestHTTPToolTruncatesLargeBody(t *testing.T) {
	big := strings.Repeat("x", 40000) // past Capture's 30000 default
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(big))
	}))
	defer srv.Close()

	execRaw, _ := json.Marshal(map[string]any{"method": "GET", "url": srv.URL})
	server, _ := newCustomHTTPTestServer(t)
	res, err := server.runHTTPTool(context.Background(), execRaw, map[string]any{}, nil)
	if err != nil {
		t.Fatalf("runHTTPTool: %v", err)
	}
	if res.IsError {
		t.Fatalf("unexpected HTTP tool error: %s", res.Flatten())
	}
	out := res.Flatten()
	if len(out) >= 40000 {
		t.Fatalf("oversized http body was not truncated: len=%d", len(out))
	}
}
