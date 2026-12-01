package server

import (
	"context"
	"testing"
	"time"
)

// Call with defer after New, before the manager's earlier Close defer. Waiting
// here prevents notification workers from consuming another test's events.
func shutdownTestServer(t *testing.T, server *Server) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := server.Shutdown(ctx); err != nil {
		t.Errorf("shutdown test server: %v", err)
	}
}
