package traffic

import (
	"fmt"
	"net/http"
	"path/filepath"
	"testing"
	"time"

	mproxy "github.com/lqqyt2423/go-mitmproxy/proxy"
)

func TestPassiveSignalsRestoreAndAIMDWindow(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "traffic")
	first, err := Open(dir, "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	first.record(newFlow("fixture.local", "GET", "/app.js", nil, []byte(`const key="AKIAIOSFODNN7EXAMPLE";`), withRespType("application/javascript")))
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	second, err := Open(dir, "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	if len(second.PassiveSignals([]string{"fixture.local"}, 10)) == 0 {
		t.Fatal("passive signals lost after restart")
	}
	if got := second.PassiveSignals([]string{}, 10); len(got) != 0 {
		t.Fatalf("empty non-nil host scope leaked cross-task signals: %+v", got)
	}
	if window := second.passive.hostWindow("fixture.local", 8); window != 8 {
		t.Fatal(window)
	}
	second.passive.enqueue(passiveSample{host: "fixture.local", status: 429})
	if window := second.passive.hostWindow("fixture.local", 8); window != 4 {
		t.Fatalf("429 did not halve window: %d", window)
	}
	second.passive.mu.Lock()
	second.passive.hosts["fixture.local"].backoffUntil = time.Time{}
	second.passive.mu.Unlock()
	for range 4 {
		second.passive.enqueue(passiveSample{host: "fixture.local", status: 200})
	}
	if window := second.passive.hostWindow("fixture.local", 8); window != 5 {
		t.Fatalf("success did not increase window by one: %d", window)
	}
}

func TestPassiveTapSecretsDebugSourceMapAndHoneypotShield(t *testing.T) {
	tr, _ := openTraffic(t)

	// 1. Secret + stack trace + JS route + sourcemap signals.
	tr.record(newFlow("api.target.local", "GET", "/static/app.js", nil,
		[]byte(`const key = "AKIAIOSFODNN7EXAMPLE"; fetch("/api/v2/admin/users");`+"\n//# sourceMappingURL=app.js.map"),
		withRespType("application/javascript")))

	tr.record(newFlow("api.target.local", "POST", "/api/v1/query", nil,
		[]byte(`Traceback (most recent call last): File "app.py", line 42`),
		withRespType("text/plain"), func(f *mproxy.Flow) { f.Response.StatusCode = 500 }))

	// 2. Honeypot / uniform catch-all 200 JSON detection across >= 12 distinct paths.
	uniformJSON := []byte(`{"status":"ok","message":"synthetic mirror response payload for any path"}`)
	for i := 0; i < 13; i++ {
		tr.record(newFlow("deceptive.target.local", "GET", fmt.Sprintf("/probe/path-%d", i), nil, uniformJSON))
	}

	// Wait briefly for async passive worker goroutine.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if len(tr.PassiveSignals(nil, 20)) >= 5 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	sigs := tr.PassiveSignals([]string{"api.target.local"}, 20)
	cats := map[string]bool{}
	for _, s := range sigs {
		cats[s.Category] = true
	}
	for _, want := range []string{"secret_exposure", "js_endpoint", "sourcemap", "debug_trace"} {
		if !cats[want] {
			t.Fatalf("missing expected passive signal category %q in %+v", want, sigs)
		}
	}

	hpSigs := tr.PassiveSignals([]string{"deceptive.target.local"}, 10)
	foundHP := false
	for _, s := range hpSigs {
		if s.Category == "honeypot_suspected" {
			foundHP = true
		}
	}
	if !foundHP {
		t.Fatalf("expected honeypot_suspected signal for >=12 identical 200 JSON paths, got %+v", hpSigs)
	}

	// 3. Verify AIMD 429 rate-limit backoff sets positive backoff and clears on 200.
	tr.passive.enqueue(passiveSample{host: "ratelimited.local", status: http.StatusTooManyRequests, ts: time.Now().Unix()})
	if wait := tr.passive.hostBackoffRemaining("ratelimited.local"); wait <= 0 {
		t.Fatal("expected positive AIMD backoff after 429")
	}
	tr.passive.enqueue(passiveSample{host: "ratelimited.local", status: http.StatusOK, ts: time.Now().Unix()})
	if wait := tr.passive.hostBackoffRemaining("ratelimited.local"); wait <= 0 {
		t.Fatalf("in-flight 200 must not erase rate-limit backoff, got %v", wait)
	}
}
