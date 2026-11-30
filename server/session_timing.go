package server

import (
	"context"
	"net/http"
	"time"
)

func (s *Server) sessionTiming(w http.ResponseWriter, r *http.Request) {
	task := s.m.ResolveTask(r.URL.Query().Get("task"))
	if task == nil {
		writeErr(w, 404, "task not found")
		return
	}
	filter, ok := parseActivitySession(r.URL.Query().Get("session"))
	if !ok || filter.NodeID == nil {
		writeErr(w, 400, "invalid worker session")
		return
	}
	store, _, err := activitySessionStore(task, filter)
	if err != nil {
		writeErr(w, 503, errDataSourceUnavailable)
		return
	}
	if store == nil {
		writeErr(w, 404, "session not found")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	timing, err := store.WorkerSessionTiming(ctx, *filter.NodeID)
	if err != nil {
		writeErr(w, 503, errDataSourceUnavailable)
		return
	}
	if timing == nil {
		writeErr(w, 404, "session not found")
		return
	}
	writeJSON(w, 200, timing)
}
