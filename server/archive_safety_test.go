package server

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"

	pgdb "github.com/Alexander4731/Vestrail/db"
	"github.com/Alexander4731/Vestrail/traffic"
)

func TestTaskArchivePreservesShutdownDuringDrain(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	engine := NewEngine(nil)
	if !engine.beginTaskOperation("42") {
		t.Fatal("could not start the pending operation")
	}
	defer engine.decInflight("42")
	s := &Server{ctx: ctx, engine: engine}
	cancel()
	if err := s.archiveTask(&pgdb.TaskArchive{TaskID: 42}); !errors.Is(err, context.Canceled) {
		t.Fatalf("archive drain returned %v, want shutdown cancellation", err)
	}
}

func archiveSafetyFixture(t *testing.T) (*Manager, *pgdb.TaskArchive, *pgdb.TaskArchiveSnapshot, *taskArchiveFileStage) {
	t.Helper()
	if _, _, err := pgdb.DSN(); err != nil {
		t.Skip(err)
	}
	m, err := NewManager(t.TempDir(), "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Close() })
	task, err := m.pg.CreateTaskWithOptions("archive safety", "isolated fixture", pgdb.TaskCreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = m.pg.Exec("DELETE FROM task_archives WHERE task_id=$1", task.ID)
		_ = m.pg.DeleteTask(task.ID)
	})
	if err := m.pg.SetPaused(task.ID, true); err != nil {
		t.Fatal(err)
	}
	id := strconv.FormatInt(task.ID, 10)
	workspace := filepath.Join(m.dir, "tasks", id)
	if err := os.MkdirAll(workspace, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(workspace, "note.txt"), []byte("fixture"), 0600); err != nil {
		t.Fatal(err)
	}
	job, err := m.pg.QueueTaskArchive(task.ID)
	if err != nil {
		t.Fatal(err)
	}
	active, err := m.pg.ClaimTaskArchiveJob(t.Context())
	if err != nil || active == nil || active.ID != job.ID {
		t.Fatalf("claim archive %d: job=%v err=%v", job.ID, active, err)
	}
	snapshot, err := m.pg.SnapshotTaskArchive(task.ID)
	if err != nil {
		t.Fatal(err)
	}
	stage, err := stageTaskArchiveFiles(m.dir, job.ID, id, task.ExplorationID)
	if err != nil {
		t.Fatal(err)
	}
	return m, active, snapshot, stage
}

func TestTaskArchiveStartupRecoveryKeepsCommittedPackages(t *testing.T) {
	for _, state := range []string{"committed", "restore queued", "metadata removed", "uncommitted", "retry package cleanup"} {
		t.Run(state, func(t *testing.T) {
			m, job, snapshot, stage := archiveSafetyFixture(t)
			id := strconv.FormatInt(job.TaskID, 10)
			path := taskArchivePath(m.dir, job.ID, id)
			original, compressed, digest, err := writeTaskArchivePackage(path, stage.payload, snapshot)
			if err != nil {
				t.Fatal(err)
			}
			switch state {
			case "uncommitted":
				if err := os.WriteFile(path+".partial", []byte("partial"), 0600); err != nil {
					t.Fatal(err)
				}
			case "retry package cleanup":
				partial := path + ".partial"
				if err := os.Mkdir(partial, 0700); err != nil {
					t.Fatal(err)
				}
				blocker := filepath.Join(partial, "fixture")
				if err := os.WriteFile(blocker, []byte("fixture"), 0600); err != nil {
					t.Fatal(err)
				}
				if err := recoverTaskArchiveStages(m.dir, m.pg); err == nil {
					t.Fatal("startup did not report package cleanup failure")
				}
				if _, err := os.Stat(filepath.Join(stage.root, "journal.json")); err != nil {
					t.Fatalf("startup removed the journal before package cleanup: %v", err)
				}
				if err := os.Remove(blocker); err != nil {
					t.Fatal(err)
				}
			default:
				if err := m.pg.CompleteTaskArchive(job.ID, snapshot, path, digest, original, compressed); err != nil {
					t.Fatal(err)
				}
			}
			switch state {
			case "restore queued":
				if _, err := m.pg.QueueTaskArchiveRestore(job.ID); err != nil {
					t.Fatal(err)
				}
			case "metadata removed":
				if _, err := m.pg.Exec("DELETE FROM task_archives WHERE id=$1", job.ID); err != nil {
					t.Fatal(err)
				}
			}
			if err := recoverTaskArchiveStages(m.dir, m.pg); err != nil {
				t.Fatal(err)
			}
			if _, err := os.Stat(stage.root); !os.IsNotExist(err) {
				t.Fatalf("staging still present: %v", err)
			}
			hot := filepath.Join(m.dir, "tasks", id, "note.txt")
			if state == "uncommitted" || state == "retry package cleanup" {
				doc, err := os.ReadFile(hot)
				if err != nil || string(doc) != "fixture" {
					t.Fatalf("hot file: %q, %v", doc, err)
				}
				for _, name := range []string{path, path + ".partial"} {
					if _, err := os.Stat(name); !os.IsNotExist(err) {
						t.Fatalf("uncommitted package still present: %v", err)
					}
				}
			} else {
				if _, err := os.Stat(hot); !os.IsNotExist(err) {
					t.Fatalf("committed staging was moved back: %v", err)
				}
				if err := extractTaskArchivePackage(path, digest, t.TempDir()); err != nil {
					t.Fatalf("committed package missing or changed: %v", err)
				}
			}
		})
	}
}

func TestTaskArchiveRestoreRetainsPackageWithoutTrafficStore(t *testing.T) {
	for _, withCount := range []bool{true, false} {
		t.Run(strconv.FormatBool(withCount), func(t *testing.T) {
			m, job, snapshot, stage := archiveSafetyFixture(t)
			dir := filepath.Join(stage.payload, "traffic")
			if err := os.MkdirAll(dir, 0700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, "traffic.json"), []byte(`{"version":1,"exchanges":[{"id":"ordinary"}],"blobs":[]}`), 0600); err != nil {
				t.Fatal(err)
			}
			if withCount {
				snapshot.DataCounts["traffic"] = 1
			}
			id := strconv.FormatInt(job.TaskID, 10)
			path := taskArchivePath(m.dir, job.ID, id)
			original, compressed, digest, err := writeTaskArchivePackage(path, stage.payload, snapshot)
			if err != nil {
				t.Fatal(err)
			}
			if err := m.pg.CompleteTaskArchive(job.ID, snapshot, path, digest, original, compressed); err != nil {
				t.Fatal(err)
			}
			if err := stage.commit(); err != nil {
				t.Fatal(err)
			}
			if _, err := m.pg.QueueTaskArchiveRestore(job.ID); err != nil {
				t.Fatal(err)
			}
			restore, err := m.pg.ClaimTaskArchiveJob(t.Context())
			if err != nil || restore == nil || restore.ID != job.ID {
				t.Fatalf("claim restore: %v, %v", restore, err)
			}
			s := &Server{m: m, ctx: t.Context()}
			if err := s.restoreTaskArchive(restore); !errors.Is(err, ErrTrafficStoreUnavailable) {
				t.Fatalf("restore error = %v", err)
			}
			if task, err := m.pg.GetTask(job.TaskID); err != nil || task != nil {
				t.Fatalf("task should still be cold: %v, %v", task, err)
			}
			if err := extractTaskArchivePackage(path, digest, t.TempDir()); err != nil {
				t.Fatalf("cold package missing or changed: %v", err)
			}
		})
	}
}

func TestTaskArchiveRestoreChecksFileConflictsBeforeImport(t *testing.T) {
	m, job, snapshot, stage := archiveSafetyFixture(t)
	if err := stage.rollback(); err != nil {
		t.Fatal(err)
	}
	tr, err := traffic.Open(filepath.Join(m.dir, "traffic"), "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	m.traffic = tr
	extracted := t.TempDir()
	id := strconv.FormatInt(job.TaskID, 10)
	for _, dir := range []string{filepath.Join(extracted, "traffic"), filepath.Join(extracted, "files", "tasks", id)} {
		if err := os.MkdirAll(dir, 0700); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(extracted, "traffic", "traffic.json"), []byte(`{"version":1,"exchanges":[{"id":"ordinary","host":"fixture.invalid","method":"GET","url":"http://fixture.invalid/"}],"blobs":[]}`), 0600); err != nil {
		t.Fatal(err)
	}
	s := &Server{m: m, ctx: t.Context()}
	if err := s.restoreTaskArchivePayload(job, snapshot, extracted); err == nil || !strings.Contains(err.Error(), "restore destination already exists") {
		t.Fatalf("restore did not report an occupied workspace: %v", err)
	}
	var rows int
	if err := tr.DB().QueryRow("SELECT count(*) FROM exchanges").Scan(&rows); err != nil || rows != 0 {
		t.Fatalf("failed restore left %d SQLite rows: %v", rows, err)
	}
}

func TestLogSinkConcurrentPublishAndUnsubscribe(t *testing.T) {
	sink := &logSinkT{cap: 8, subs: make(map[chan LogLine]struct{})}
	var workers sync.WaitGroup
	for range 4 {
		workers.Go(func() {
			for range 200 {
				sink.add(LogLine{Text: "fixture"})
			}
		})
		workers.Go(func() {
			for range 200 {
				_, unsubscribe := sink.subscribe()
				unsubscribe()
			}
		})
	}
	workers.Wait()
	if _, cursor := sink.recent(0, 8); cursor != 800 {
		t.Fatalf("log cursor=%d, want 800", cursor)
	}
}

func TestTaskArchiveCompactsExportedTrafficAndRejectsUnavailableHotStore(t *testing.T) {
	m, job, _, stage := archiveSafetyFixture(t)
	if err := stage.rollback(); err != nil {
		t.Fatal(err)
	}
	const host = "archive-safety.invalid"
	if _, err := m.pg.Assets().UpsertRootDomain(pgdb.UpsertRootDomainReq{Domain: host, TaskID: job.TaskID}); err != nil {
		t.Fatal(err)
	}
	tr, err := traffic.Open(filepath.Join(m.dir, "traffic"), "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	// Keep the store under the test's cleanup even before the Manager uses it.
	t.Cleanup(func() {
		if m.traffic == nil {
			_ = tr.Close()
		}
	})
	if _, err := tr.DB().Exec("INSERT INTO exchanges(id,ts,host,method,url_template,url,status,content_type,req_len,resp_len,path) VALUES(?,?,?,'GET','/',?,200,'text/plain',0,0,'')", "ordinary", 1, host, "http://"+host+"/"); err != nil {
		t.Fatal(err)
	}
	if _, err := tr.DB().Exec("INSERT INTO exchange_bodies(id,req_head,resp_head) VALUES(?,?,?)", "ordinary", "GET / HTTP/1.1", "HTTP/1.1 200 OK"); err != nil {
		t.Fatal(err)
	}
	s := &Server{m: m, ctx: t.Context(), engine: NewEngine(m)}
	if err := s.archiveTask(job); !errors.Is(err, ErrTrafficStoreUnavailable) {
		t.Fatalf("archive without available store: %v", err)
	}
	m.traffic = tr
	if err := s.archiveTask(job); err != nil {
		t.Fatal(err)
	}
	var count int
	if err := tr.DB().QueryRow("SELECT count(*) FROM exchanges WHERE id=?", "ordinary").Scan(&count); err != nil || count != 0 {
		t.Fatalf("archive did not compact exported hot traffic: count=%d, err=%v", count, err)
	}
	archive, err := m.pg.GetTaskArchive(job.ID)
	if err != nil || archive == nil || archive.ArchivedAt == nil {
		t.Fatalf("archive was not committed: %v, %v", archive, err)
	}
	extracted := t.TempDir()
	if err := extractTaskArchivePackage(archive.ArchivePath, archive.SHA256, extracted); err != nil {
		t.Fatal(err)
	}
	hasTraffic, err := traffic.ArchiveHasTraffic(filepath.Join(extracted, "traffic"))
	if err != nil || !hasTraffic {
		t.Fatalf("package traffic missing: %v", err)
	}
}
