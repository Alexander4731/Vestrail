package agent

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestStreamIdleCancelsHTTPRead(t *testing.T) {
	for _, userCancel := range []bool{false, true} {
		t.Run(map[bool]string{false: "idle", true: "parent cancellation"}[userCancel], func(t *testing.T) {
			done := make(chan struct{})
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(200)
				w.(http.Flusher).Flush()
				<-r.Context().Done()
				close(done)
			}))
			defer srv.Close()
			parent, stop := context.WithCancel(context.Background())
			defer stop()
			ctx, cancel := context.WithCancelCause(parent)
			req, _ := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL, nil)
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			timeout := 30 * time.Millisecond
			if userCancel {
				timeout = time.Second
			}
			body := newIdleWatchdogBody(resp.Body, parent, cancel, timeout)
			defer body.Close()
			if userCancel {
				stop()
			}
			_, err = io.ReadAll(body)
			want := ErrStreamIdleTimeout
			if userCancel {
				want = context.Canceled
			}
			if !errors.Is(err, want) {
				t.Fatalf("got %v want %v", err, want)
			}
			select {
			case <-done:
			case <-time.After(time.Second):
				t.Fatal("HTTP request was not canceled")
			}
		})
	}
}
