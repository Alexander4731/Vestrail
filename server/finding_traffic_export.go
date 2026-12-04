package server

import (
	"archive/zip"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"strings"
	"syscall"
	"time"

	"github.com/Alexander4731/Vestrail/db"
	"github.com/Alexander4731/Vestrail/evidence"
	"github.com/Alexander4731/Vestrail/report"
)

func findingExportFailure(w http.ResponseWriter, operation string, err error) {
	// Driver details and file paths may contain private configuration. Keep
	// the operation and machine error code without logging raw error text.
	var errno syscall.Errno
	var pg interface{ SQLState() string }
	switch {
	case errors.As(err, &errno):
		log.Printf("[finding-export] %s: errno=%d", operation, errno)
	case errors.As(err, &pg):
		log.Printf("[finding-export] %s: SQLSTATE=%s", operation, pg.SQLState())
	default:
		log.Printf("[finding-export] %s: %T", operation, err)
	}
	writeErr(w, http.StatusInternalServerError, "发现导出暂时不可用")
}

func writeFindingSummary(w http.ResponseWriter, findings []*db.DBFinding, now time.Time) {
	w.Header().Set("Content-Disposition", fmt.Sprintf(`attachment; filename="findings-summary-%s.json"`, now.Format("20060102-150405")))
	writeJSON(w, http.StatusOK, struct {
		Format   string              `json:"format"`
		Findings []report.SummaryRow `json:"findings"`
	}{"finding-summary/v1", report.SummaryRows(findings)})
}

type exportMember struct {
	Name string `json:"name"`
	Kind string `json:"kind"`
}

func writeFindingsEvidenceZip(out io.Writer, findings []*db.DBFinding, stage string, now time.Time) error {
	zw := zip.NewWriter(out)
	if err := writeFindingsZipEntries(zw, findings, stage, now); err != nil {
		zw.Close()
		return err
	}
	return zw.Close()
}

func writeFindingsZipEntries(zw *zip.Writer, findings []*db.DBFinding, stage string, now time.Time) error {
	store := evidence.New(nil, nil, stage) // private export copy; not subject to GC
	var members []exportMember
	create := func(name, kind string) (io.Writer, error) {
		members = append(members, exportMember{name, kind})
		return zw.Create(name)
	}
	used := map[string]int{}
	for _, f := range findings {
		base := report.FindingFilename(f)
		name := base
		if n := used[base]; n > 0 {
			name = fmt.Sprintf("%s-%d.md", strings.TrimSuffix(base, ".md"), n+1)
		}
		used[base]++
		w, err := create(name, "finding_markdown")
		if err != nil {
			return err
		}
		if _, err = io.WriteString(w, report.SingleFindingMarkdown(f, now)); err != nil {
			return err
		}
		for _, b := range f.TrafficBindings {
			prefix := fmt.Sprintf("evidence/%d/%d/", f.ID, b.ID)
			w, err := create(prefix+"manifest.json", "binding_metadata_with_headers")
			if err != nil {
				return err
			}
			if err = json.NewEncoder(w).Encode(b); err != nil {
				return err
			}
			for _, side := range []string{"request", "response"} {
				if err := func() error {
					body, _, err := store.OpenBody(b.Snapshot, side)
					if err != nil {
						return err
					}
					defer body.Close()
					w, err := create(prefix+side+".http", "reconstructed_http")
					if err != nil {
						return err
					}
					head := b.Snapshot.ReqHead
					if side == "response" {
						head = b.Snapshot.RespHead
					}
					if _, err = io.WriteString(w, strings.TrimRight(head, "\r\n")+"\n\n"); err != nil {
						return err
					}
					if _, err = io.Copy(w, body); err != nil {
						return err
					}
					if _, err = body.Seek(0, io.SeekStart); err != nil {
						return err
					}
					w, err = create(prefix+side+".bin", "original_body")
					if err != nil {
						return err
					}
					_, err = io.Copy(w, body)
					return err
				}(); err != nil {
					return err
				}
			}
		}
	}
	w, err := create("manifest.json", "archive_inventory")
	if err != nil {
		return err
	}
	return json.NewEncoder(w).Encode(struct {
		Format  string         `json:"format"`
		Members []exportMember `json:"members"`
	}{"finding-evidence/v1", members})
}

func buildFindingsEvidenceZip(path string, findings []*db.DBFinding, stage string, now time.Time) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	writeErr := writeFindingsEvidenceZip(f, findings, stage, now)
	syncErr := f.Sync()
	closeErr := f.Close()
	if err := errors.Join(writeErr, syncErr, closeErr); err != nil {
		return err
	}
	// Re-read every compressed entry to validate the finished ZIP, including CRCs,
	// before the caller starts an HTTP download response.
	archive, err := zip.OpenReader(path)
	if err != nil {
		return err
	}
	defer archive.Close()
	for _, entry := range archive.File {
		r, err := entry.Open()
		if err != nil {
			return err
		}
		_, readErr := io.Copy(io.Discard, r)
		if err := errors.Join(readErr, r.Close()); err != nil {
			return err
		}
	}
	return nil
}
