package server

import (
	"archive/zip"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
)

func TestFindingExportRejectsUnknownFormatBeforeDatabase(t *testing.T) {
	w := httptest.NewRecorder()
	(&Server{}).findingsExport(w, httptest.NewRequest("GET", "/?scope=all&format=typo", nil))
	if w.Code != 400 || !strings.Contains(w.Body.String(), "bad format") {
		t.Fatal(w.Code, w.Body)
	}
}

func TestFindingsExportDisclosureContract(t *testing.T) {
	s, f, req := trafficEvidenceServer(t)
	const id = "synthetic-flow"
	seedServerEvidenceFlow(t, s, id, []byte("BODY-CANARY\x00\xff"))
	if _, err := s.m.traffic.DB().Exec("UPDATE exchanges SET url='http://evidence.local/URL-CANARY',req_len=? WHERE id=?", len("REQUEST-BODY-CANARY"), id); err != nil {
		t.Fatal(err)
	}
	if _, err := s.m.traffic.DB().Exec("UPDATE exchange_bodies SET req_head='HEADER-CANARY',resp_head='RESPONSE-HEADER-CANARY', req_body=? WHERE id=?", []byte("REQUEST-BODY-CANARY"), id); err != nil {
		t.Fatal(err)
	}
	if _, err := s.m.pg.Exec("UPDATE findings SET name='NAME-CANARY', summary='SUMMARY-CANARY',evidence='EVIDENCE-CANARY',report='REPORT-CANARY' WHERE id=$1", f.FindingID); err != nil {
		t.Fatal(err)
	}
	bind := req("POST", fmt.Sprintf("/api/exploration/findings/%d/traffic", f.FindingID), `{"traffic_refs":[{"traffic_id":"synthetic-flow","note":"NOTE-CANARY"}]}`)
	if bind.Code != 200 {
		t.Fatal(bind.Code, bind.Body)
	}
	base := fmt.Sprintf("/api/exploration/findings/export?scope=selected&ids=%d&format=", f.FindingID)
	sum := req("GET", base+"report-only", "")
	if sum.Code != 200 || !strings.Contains(sum.Header().Get("Content-Disposition"), "findings-summary-") || strings.Contains(sum.Header().Get("Content-Disposition")+sum.Body.String(), "CANARY") {
		t.Fatal(sum.Code, sum.Body)
	}
	var envelope struct {
		Format   string
		Findings []map[string]any
	}
	if err := json.Unmarshal(sum.Body.Bytes(), &envelope); err != nil || envelope.Format != "finding-summary/v1" || len(envelope.Findings) != 1 {
		t.Fatal(err, sum.Body)
	}
	allowed := []string{"finding_id", "severity", "manual_status", "verification_state", "assurance", "evidence_version", "verification_evidence_version", "stale"}
	if len(envelope.Findings[0]) != len(allowed) {
		t.Fatal(envelope.Findings)
	}
	for _, key := range allowed {
		if _, ok := envelope.Findings[0][key]; !ok {
			t.Fatal(key, envelope.Findings)
		}
	}
	raw := req("GET", base+"md-zip", "")
	if raw.Code != 200 {
		t.Fatal(raw.Code, raw.Body)
	}
	z, err := zip.NewReader(bytes.NewReader(raw.Body.Bytes()), int64(raw.Body.Len()))
	if err != nil {
		t.Fatal(err)
	}
	var inventory struct {
		Format  string
		Members []exportMember
	}
	var all strings.Builder
	for _, entry := range z.File {
		r, err := entry.Open()
		if err != nil {
			t.Fatal(err)
		}
		b, err := io.ReadAll(r)
		r.Close()
		if err != nil {
			t.Fatal(err)
		}
		all.WriteString(entry.Name)
		all.Write(b)
		if entry.Name == "manifest.json" {
			if err := json.Unmarshal(b, &inventory); err != nil {
				t.Fatal(err)
			}
		}
		if strings.HasSuffix(entry.Name, "/response.bin") && !bytes.Equal(b, []byte("BODY-CANARY\x00\xff")) {
			t.Fatal("body bytes changed")
		}
	}
	if len(inventory.Members) != len(z.File) || inventory.Format != "finding-evidence/v1" {
		t.Fatal(inventory)
	}
	for i, m := range inventory.Members {
		if m.Name != z.File[i].Name || m.Kind == "" {
			t.Fatal(m, z.File[i].Name)
		}
	}
	for _, mark := range []string{"BODY-CANARY", "REQUEST-BODY-CANARY", "HEADER-CANARY", "RESPONSE-HEADER-CANARY", "URL-CANARY", "NAME-CANARY", "SUMMARY-CANARY", "EVIDENCE-CANARY", "REPORT-CANARY", "NOTE-CANARY"} {
		if !strings.Contains(all.String(), mark) {
			t.Errorf("missing %s in original archive", mark)
		}
	}
	for _, tc := range []struct{ format, marker string }{{"json", `"verification":`}, {"md-single", "人工处置："}, {"csv-v2", "验证记录版本"}, {"csv", "流量证据ID"}} {
		w := req("GET", base+tc.format, "")
		if w.Code != 200 || !strings.Contains(w.Body.String(), tc.marker) {
			t.Fatal(tc.format, w.Code, w.Body)
		}
		if tc.format == "csv" && strings.Contains(w.Body.String(), "验证记录版本") {
			t.Fatal("legacy columns changed")
		}
	}
	// Directory is deliberately absent. The error contains an internal absolute
	// path, which belongs in the server log and not in the download response.
	unavailable := filepath.Join(t.TempDir(), "STAGING-PATH-CANARY")
	for _, key := range []string{"TMP", "TEMP", "TMPDIR"} {
		t.Setenv(key, unavailable)
	}
	fail := req("GET", base+"md-zip", "")
	var public struct {
		Error string `json:"error"`
	}
	if err := json.Unmarshal(fail.Body.Bytes(), &public); err != nil || fail.Code != 500 || public.Error != "发现导出暂时不可用" || fail.Header().Get("Content-Disposition") != "" {
		t.Fatal(fail.Code, fail.Body)
	}
	// The report-only path should remain independent of staging I/O.
	if w := req("GET", base+"report-only", ""); w.Code != 200 {
		t.Fatal(w.Code, w.Body)
	}
}
