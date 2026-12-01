package server

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Alexander4731/Vestrail/selfupdate"
	"github.com/Alexander4731/Vestrail/sidequestion"
)

func TestWorkspaceHidesRuntimeState(t *testing.T) {
	data := t.TempDir()
	s := &Server{m: &Manager{dir: data}}
	for _, dir := range []string{"postgres", ".delete-staging", "logs", "noa", ".private"} {
		if err := os.MkdirAll(filepath.Join(data, dir), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(data, dir, "state"), []byte("internal"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(data, "postgres-admin.dpapi"), []byte("internal"), 0600); err != nil {
		t.Fatal(err)
	}
	root := httptest.NewRecorder()
	s.wsList(root, httptest.NewRequest("GET", "/", nil))
	if root.Code != 200 || !strings.Contains(root.Body.String(), `"entries":[]`) {
		t.Fatalf("root listing: %d %s", root.Code, root.Body.String())
	}
	for _, path := range []string{"postgres/state", ".delete-staging/state", "logs/state", "noa/state", ".private/state", "postgres-admin.dpapi"} {
		wantStatus := http.StatusForbidden
		if strings.HasPrefix(path, ".private/") {
			// Private paths are rejected by path resolution before managed-file checks.
			wantStatus = http.StatusBadRequest
		}
		for method, handler := range map[string]http.HandlerFunc{"read": s.wsRead, "download": s.wsDownload, "delete": s.wsDelete} {
			response := httptest.NewRecorder()
			handler(response, httptest.NewRequest("GET", "/?path="+url.QueryEscape(path), nil))
			if response.Code != wantStatus {
				t.Fatalf("%s %s returned %d", method, path, response.Code)
			}
		}
		write := httptest.NewRecorder()
		s.wsWrite(write, httptest.NewRequest("POST", "/", strings.NewReader(fmt.Sprintf(`{"path":%q,"content":"x"}`, path))))
		if write.Code != wantStatus {
			t.Fatalf("write of %s: %d", path, write.Code)
		}
		if data, err := os.ReadFile(filepath.Join(data, filepath.FromSlash(path))); err != nil || string(data) != "internal" {
			t.Fatalf("protected file %s changed: %q, %v", path, data, err)
		}
	}
	var body bytes.Buffer
	form := multipart.NewWriter(&body)
	if _, err := form.CreateFormFile("file", "state"); err != nil {
		t.Fatal(err)
	}
	if err := form.Close(); err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest("POST", "/?path=postgres", &body)
	request.Header.Set("Content-Type", form.FormDataContentType())
	upload := httptest.NewRecorder()
	s.wsUpload(upload, request)
	if upload.Code != http.StatusForbidden {
		t.Fatalf("upload returned %d", upload.Code)
	}
}

func TestShutdownEndsOpenStreams(t *testing.T) {
	for _, route := range []string{"logs", "update"} {
		t.Run(route, func(t *testing.T) {
			appCtx, stop := context.WithCancel(t.Context())
			defer stop()
			app := &Server{ctx: appCtx}
			handler := app.streamLogs
			if route == "update" {
				handler = app.updateStream
			}
			server := httptest.NewServer(http.HandlerFunc(handler))
			defer server.Close()
			res, err := server.Client().Get(server.URL)
			if err != nil {
				t.Fatal(err)
			}
			defer res.Body.Close()
			if res.Header.Get("Content-Type") != "text/event-stream" {
				t.Fatalf("stream was not established: %v", res.StatusCode)
			}
			stop()
			ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
			defer cancel()
			if err := server.Config.Shutdown(ctx); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestShutdownWaitsForSideQuestionWrites(t *testing.T) {
	root, stop := context.WithCancelCause(t.Context())
	defer stop(context.Canceled)
	_, cancel := context.WithCancel(root)
	draining := make(chan struct{})
	answerFinished := make(chan struct{})
	snapshotsFinished := make(chan struct{})
	q := &sideQuestionState{done: snapshotsFinished, runs: map[string]sideRun{"answer": {cancel: func() { cancel(); close(draining) }}}}
	q.wg.Add(1)
	go func() { <-answerFinished; q.wg.Done() }()
	app := &Server{ctx: root, stop: stop, side: q, engine: &Engine{}, m: &Manager{}}
	result := make(chan error, 1)
	go func() { result <- app.Shutdown(t.Context()) }()
	<-draining
	select {
	case err := <-result:
		t.Fatalf("shutdown returned before pending writes: %v", err)
	default:
	}
	close(answerFinished)
	close(snapshotsFinished)
	select {
	case err := <-result:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("shutdown did not finish")
	}
}

func TestSideQuestionTerminalRetryKeepsUnwrittenAnswer(t *testing.T) {
	exchange := sidequestion.Exchange{ID: "test", SessionKey: "task-8-exp-10-main", Status: "completed", Answer: "saved answer", Sequence: 7}
	q := &sideQuestionState{pendingTerminal: map[string]sidequestion.Exchange{exchange.ID: exchange}}
	transient := errors.New("store unavailable")
	save := func(context.Context, sidequestion.Exchange) (bool, error) { return false, transient }
	if err := q.flushTerminals(t.Context(), "8", save); !errors.Is(err, transient) || !q.owns(exchange.ID) {
		t.Fatalf("terminal state lost: %v", err)
	}
	save = func(_ context.Context, got sidequestion.Exchange) (bool, error) {
		if got.Answer != exchange.Answer || got.Sequence != exchange.Sequence {
			t.Fatalf("wrong terminal state: %+v", got)
		}
		return true, nil
	}
	if err := q.flushTerminals(t.Context(), "", save); err != nil || q.owns(exchange.ID) {
		t.Fatalf("terminal state not cleared: %v", err)
	}
}

func TestCustomHTTPResponseCompleteness(t *testing.T) {
	for _, size := range []int{-1, 4, (1 << 20) + 1} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				if size < 0 {
					w.Header().Set("Content-Length", "100")
					fmt.Fprint(w, "part")
					return
				}
				fmt.Fprint(w, strings.Repeat("x", size))
			}))
			defer target.Close()
			s, _ := newCustomHTTPTestServer(t)
			spec, err := json.Marshal(httpExec{URL: target.URL})
			if err != nil {
				t.Fatal(err)
			}
			result, err := s.runHTTPTool(t.Context(), spec, nil, nil)
			switch {
			case err != nil:
				t.Fatal(err)
			case size < 0:
				if !result.IsError || !strings.Contains(result.Flatten(), "unexpected EOF") {
					t.Fatalf("short body was accepted: %s", result.Flatten())
				}
			default:
				want := fmt.Sprintf(`"truncated":%t`, size > 1<<20)
				if result.IsError || !strings.Contains(result.Flatten(), want) {
					t.Fatalf("missing %s from result (%d bytes)", want, len(result.Flatten()))
				}
			}
		})
	}
}

func TestTrustedProxyCIDRs(t *testing.T) {
	t.Setenv("VESTRAIL_TRUSTED_PROXIES", "172.20.0.0/24, fd00:1234::2, bad")
	app := &Server{trustedProxies: configuredTrustedProxies()}
	handler := app.Handler()
	for _, peer := range []struct {
		addr string
		ok   bool
	}{{"172.20.0.8:1234", true}, {"[fd00:1234::2]:1234", true}, {"172.21.0.8:1234", false}} {
		req := httptest.NewRequest("OPTIONS", "http://engine/api/health", nil)
		req.RemoteAddr = peer.addr
		req.Header.Set("Origin", "https://vestrail.example")
		req.Header.Set("X-Forwarded-Host", "vestrail.example")
		req.Header.Set("X-Forwarded-Proto", "https")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if (rec.Header().Get("Access-Control-Allow-Origin") != "") != peer.ok {
			t.Fatalf("unexpected Origin response for %s", peer.addr)
		}
		rec = httptest.NewRecorder()
		setAuthCookie(rec, req, "fixture", app.trustedProxies...)
		if rec.Result().Cookies()[0].Secure != peer.ok {
			t.Fatalf("unexpected cookie flags for %s", peer.addr)
		}
	}
}

func TestUpdateTargetMismatchAndStatus(t *testing.T) {
	key, _, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	previousKey := selfupdate.ReleasePublicKey
	selfupdate.ReleasePublicKey = base64.StdEncoding.EncodeToString(key)
	t.Cleanup(func() { selfupdate.ReleasePublicKey = previousKey })
	relCache.mu.Lock()
	prev, prevErr, at := relCache.rel, relCache.err, relCache.at
	relCache.rel, relCache.err, relCache.at = &selfupdate.Release{TagName: "v1.2.4"}, nil, time.Now()
	relCache.mu.Unlock()
	t.Cleanup(func() {
		relCache.mu.Lock()
		defer relCache.mu.Unlock()
		relCache.rel, relCache.err, relCache.at = prev, prevErr, at
	})
	s := &Server{m: &Manager{}}
	request := httptest.NewRequest("POST", "/api/update/apply?confirm_degraded=true", strings.NewReader(`{"target":"v1.2.3"}`))
	response := httptest.NewRecorder()
	s.updateApply(response, request)
	if response.Code != http.StatusConflict || !strings.Contains(response.Body.String(), "update_target_changed") {
		t.Fatalf("update target was not rejected: %d %s", response.Code, response.Body.String())
	}
	response = httptest.NewRecorder()
	s.updateStatus(response, httptest.NewRequest("GET", "/api/update/status", nil))
	if response.Code != 200 || !strings.Contains(response.Body.String(), `"running":false`) {
		t.Fatalf("update was started: %d %s", response.Code, response.Body.String())
	}
}
