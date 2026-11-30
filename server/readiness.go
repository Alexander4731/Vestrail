package server

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"github.com/Alexander4731/Vestrail/config"
	"github.com/Alexander4731/Vestrail/selfupdate"
)

// UpdateDegradation reports component problems independently of HTTP liveness.
func (s *Server) UpdateDegradation() []string {
	reasons := []string{}
	if s.m.traffic == nil {
		reasons = append(reasons, "traffic_store_unavailable")
	} else if s.m.trafficRecoveryFailed {
		reasons = append(reasons, "traffic_recovery_failed")
	} else if s.m.proxyAddr != "" && !s.m.traffic.ProxyListening() {
		reasons = append(reasons, "traffic_proxy_unavailable")
	}
	if s.archiveRecoveryFailed {
		reasons = append(reasons, "archive_recovery_failed")
	}
	if len(s.archiveIsolated) != 0 {
		reasons = append(reasons, "archive_recovery_isolated")
	}
	return reasons
}

func (s *Server) systemReadiness(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	var superuser bool
	var oldest int64
	err := s.m.pg.QueryRowContext(ctx, `
SELECT COALESCE((SELECT rolsuper FROM pg_roles WHERE rolname=current_user), false),
       COALESCE((SELECT GREATEST(0, EXTRACT(EPOCH FROM now() - min(requested_at)))::bigint
			FROM task_archives WHERE state IN ('archive_queued','restore_queued','delete_queued')), 0)
`).Scan(&superuser, &oldest)
	reasons := s.UpdateDegradation()
	if err != nil {
		reasons = append(reasons, "database_unavailable")
	}
	var runtimeManifest struct {
		Launcher   string `json:"launcher"`
		PostgreSQL string `json:"postgresql"`
		Node       string `json:"node"`
		Python     string `json:"python"`
		Chrome     string `json:"chrome"`
	}
	var bundledRuntime any
	runtimeBehind := false
	if raw, err := os.ReadFile(filepath.Join(config.BaseDir(), "runtime", "manifest.json")); err == nil && json.Unmarshal(raw, &runtimeManifest) == nil {
		bundledRuntime = runtimeManifest
		order, comparable := selfupdate.CompareVersions(BuildVersion, runtimeManifest.Launcher)
		runtimeBehind = comparable && order > 0
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ready":                        len(reasons) == 0,
		"database":                     err == nil,
		"db_superuser_active":          superuser,
		"traffic_store":                s.m.traffic != nil && !s.m.trafficRecoveryFailed,
		"traffic_proxy_configured":     s.m.proxyAddr != "",
		"traffic_proxy_listening":      s.m.traffic != nil && s.m.traffic.ProxyListening(),
		"archive_worker":               s.archiveReady && s.ctx.Err() == nil,
		"oldest_archive_queue_seconds": oldest,
		"degraded_reasons":             reasons,
		"runtime_manifest":             bundledRuntime,
		"runtime_behind":               runtimeBehind,
	})
}
