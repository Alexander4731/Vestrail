package mcphttp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func TestHTTPClosedClientSendsNoMoreRequests(t *testing.T) {
	for _, sid := range []string{"", "fixture-session"} {
		t.Run("session="+sid, func(t *testing.T) {
			var posts, deletes atomic.Int32
			listStarted := make(chan struct{})
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodDelete {
					deletes.Add(1)
					w.WriteHeader(http.StatusNoContent)
					return
				}
				posts.Add(1)
				var request rpcRequest
				if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
					t.Error(err)
					return
				}
				switch request.Method {
				case "initialize":
					if sid != "" {
						w.Header().Set("Mcp-Session-Id", sid)
					}
					fmt.Fprintf(w, "{\"jsonrpc\":\"2.0\",\"id\":%d,\"result\":{}}", request.ID)
				case "notifications/initialized":
					w.WriteHeader(http.StatusAccepted)
				case "tools/list":
					close(listStarted)
					select {
					case <-r.Context().Done():
					case <-time.After(4 * time.Second):
						t.Error("local cancellation not observed")
					}
				default:
					t.Errorf("unexpected request: %s", request.Method)
				}
			}))
			defer server.Close()
			handshake, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			client, err := New(handshake, "fixture", server.URL, nil, false)
			cancel() // does not own an established session
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			listErr := make(chan error, 1)
			go func() { _, err := client.Tools(context.Background()); listErr <- err }()
			select {
			case <-listStarted:
			case <-time.After(3 * time.Second):
				t.Fatal("list never admitted")
			}
			closed := make(chan error, 2)
			go func() { closed <- client.Close() }()
			go func() { closed <- client.Close() }()
			for range 2 {
				if err := <-closed; err != nil {
					t.Fatal(err)
				}
			}
			if err := <-listErr; !errors.Is(err, context.Canceled) {
				t.Fatalf("list cancellation: %v", err)
			}
			if _, err := client.Tools(context.Background()); !errors.Is(err, errClientClosed) {
				t.Fatalf("closed Tools: %v", err)
			}
			if _, err := client.Call(context.Background(), "unused", nil); !errors.Is(err, errClientClosed) {
				t.Fatalf("closed Call: %v", err)
			}
			var wantDeletes int32
			if sid != "" {
				wantDeletes = 1
			}
			if posts.Load() != 3 || deletes.Load() != wantDeletes {
				t.Fatalf("unexpected POST/DELETE counts: %d/%d", posts.Load(), deletes.Load())
			}
		})
	}
}
