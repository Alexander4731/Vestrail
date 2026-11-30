package server

import (
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Alexander4731/Vestrail/db"
)

func TestV6ArchiveValidatesStreamsBeforeRestore(t *testing.T) {
	root := t.TempDir()
	snapshot := &db.TaskArchiveSnapshot{
		FormatVersion: db.TaskArchiveStreamingVersion, ExplorationID: 42, TaskID: 8,
		StreamedTables: map[string]string{}, StreamDigests: map[string]db.ArchiveStreamDigest{},
		DataCounts: map[string]int64{"exploration_nodes": 1},
	}
	for _, table := range archiveStreamTables {
		path := db.TaskArchiveStreamPath(snapshot.FormatVersion, table)
		snapshot.StreamedTables[table] = path
		target := filepath.Join(root, filepath.FromSlash(path))
		if err := os.MkdirAll(filepath.Dir(target), 0o700); err != nil {
			t.Fatal(err)
		}
		content := ""
		if table == "exploration_nodes" {
			content = "{\"id\":1,\"exploration_id\":42,\"kind\":\"goal\"}\n"
		}
		if err := os.WriteFile(target, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		digest, err := taskArchiveStreamDigest(t.Context(), target)
		if err != nil {
			t.Fatal(err)
		}
		snapshot.StreamDigests[table] = digest
	}
	archive := filepath.Join(t.TempDir(), "v6.tar.zst")
	_, _, hash, err := writeTaskArchivePackage(archive, root, snapshot)
	if err != nil {
		t.Fatal(err)
	}
	extracted := t.TempDir()
	if err := extractTaskArchivePackage(archive, hash, extracted); err != nil {
		t.Fatal(err)
	}
	streams, closeStreams, err := openTaskArchiveStreams(t.Context(), snapshot, extracted)
	if err != nil {
		t.Fatal(err)
	}
	graph, err := io.ReadAll(streams["exploration_nodes"])
	closeStreams()
	if err != nil || !strings.Contains(string(graph), `"exploration_id":42`) {
		t.Fatalf("verified stream was not reset: %q, %v", graph, err)
	}
	path := filepath.Join(extracted, filepath.FromSlash(snapshot.StreamedTables["activity"]))
	if err := os.WriteFile(path, []byte("{}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	_, closeStreams, err = openTaskArchiveStreams(t.Context(), snapshot, extracted)
	defer closeStreams()
	if err == nil {
		t.Fatal("tampered activity stream was accepted")
	}
}
