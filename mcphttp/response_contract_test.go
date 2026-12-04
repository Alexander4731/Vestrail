package mcphttp

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestHTTPRejectsResponseForAnotherRequest(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request rpcRequest
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(rpcResponse{JSONRPC: "2.0", ID: request.ID + 1, Result: json.RawMessage(`{}`)})
	}))
	defer srv.Close()
	c := &Client{http: srv.Client(), url: srv.URL, limit: defaultMessageLimit}
	_, err := c.call(context.Background(), "tools/list", nil)
	if err == nil || !strings.Contains(err.Error(), "response ID") {
		t.Fatalf("accepted a different request's response: %v", err)
	}
}
