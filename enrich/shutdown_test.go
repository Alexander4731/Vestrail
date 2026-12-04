package enrich

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

type shutdownRoundTrip func(*http.Request) (*http.Response, error)

func (f shutdownRoundTrip) RoundTrip(request *http.Request) (*http.Response, error) {
	return f(request)
}

func TestEnrichCloseCancelsHTTP(t *testing.T) {
	started := make(chan struct{})
	cancelled := make(chan struct{})
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		select {
		case <-r.Context().Done():
			close(cancelled)
		case <-release:
			// End without a response so the baseline's uncancelled request does
			// not proceed into persistence against a nil fixture asset store.
			connection, _, err := w.(http.Hijacker).Hijack()
			if err == nil {
				connection.Close()
			}
		}
	}))
	defer server.Close()
	defer close(release)
	engine := New(nil, nil, 1)
	defer engine.Close()
	engine.ProbeSite(1, server.URL)
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("local HTTP fixture did not start")
	}
	closed := make(chan struct{})
	go func() { engine.Close(); close(closed) }()
	select {
	case <-cancelled:
	case <-time.After(time.Second):
		t.Fatal("closing enrichment did not cancel its HTTP request")
	}
	select {
	case <-closed:
	case <-time.After(time.Second):
		t.Fatal("enrichment close did not wait for the cancelled worker")
	}
}

func TestEnrichCloseContextTimeoutAndRetry(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	ctx, cancel := context.WithCancel(context.Background())
	engine := &Engine{
		jobs: make(chan job, queueSize), closed: make(chan struct{}), done: make(chan struct{}),
		ctx: ctx, cancel: cancel,
		client: &http.Client{Transport: shutdownRoundTrip(func(*http.Request) (*http.Response, error) {
			close(started)
			<-release // deliberate non-cancellable transport, modelling blocked work
			return nil, errors.New("test transport released")
		})},
	}
	engine.workers.Add(1)
	go engine.worker()
	engine.ProbeSite(1, "http://test.invalid")
	<-started
	deadline, deadlineCancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer deadlineCancel()
	if err := engine.CloseContext(deadline); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("blocked worker close error=%v", err)
	}
	select {
	case <-engine.done:
		t.Fatal("blocked worker was reported complete")
	default:
	}
	close(release)
	retry, retryCancel := context.WithTimeout(context.Background(), time.Second)
	defer retryCancel()
	if err := engine.CloseContext(retry); err != nil {
		t.Fatalf("retry close after release: %v", err)
	}
	if err := engine.CloseContext(deadline); err != nil {
		t.Fatalf("already-complete close must remain idempotent: %v", err)
	}
}

func TestEnrichCloseRejectsAndReleasesQueuedJobs(t *testing.T) {
	engine := New(nil, nil, 1)
	for index := range queueSize {
		// Unknown job kinds exercise the queue without external DNS or HTTP.
		engine.enqueue(job{kind: jobKind(99), id: int64(index + 1), arg: "test"})
	}
	engine.Close()
	for index := range 100 {
		engine.enqueue(job{kind: jobKind(99), id: int64(index + 1), arg: "test-after-close"})
	}
	if len(engine.jobs) != 0 {
		t.Fatalf("closed enrichment retained %d queued jobs", len(engine.jobs))
	}
	engine.cool.Range(func(key, value any) bool {
		t.Error("closed enrichment retained cooldown entries")
		return false
	})
}

func TestEnrichCloseConcurrent(t *testing.T) {
	engine := New(nil, nil, 4)
	var callers sync.WaitGroup
	for range 8 {
		callers.Go(func() {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			if err := engine.CloseContext(ctx); err != nil {
				t.Errorf("concurrent close: %v", err)
			}
		})
	}
	callers.Wait()
}

func TestEnrichCloseReleasesIdleWorkers(t *testing.T) {
	count := func() int {
		buffer := make([]byte, 1<<20)
		length := runtime.Stack(buffer, true)
		return strings.Count(string(buffer[:length]), "enrich.(*Engine).worker(")
	}
	before := count()
	for range 10 {
		engine := New(nil, nil, 4)
		engine.Close()
	}
	if after := count(); after > before {
		t.Fatalf("idle enrichment workers retained: before=%d after=%d", before, after)
	}
}

func TestEnrichCloseContextNil(t *testing.T) {
	var engine *Engine
	if err := engine.CloseContext(context.Background()); err != nil {
		t.Fatal(err)
	}
	engine.Close()
}
