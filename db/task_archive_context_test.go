package db

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"
	"time"
)

func TestTaskArchiveSnapshotCancelsMigrationLockWait(t *testing.T) {
	database, err := Open(testDSN(t))
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	lock, err := database.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Close()
	if _, err := lock.ExecContext(t.Context(), `SELECT pg_advisory_lock($1)`, schemaMigrationLockKey); err != nil {
		t.Fatal(err)
	}
	stop := make(chan struct{})
	released := make(chan error, 1)
	go func() {
		timer := time.NewTimer(400 * time.Millisecond)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-stop:
		}
		_, err := lock.ExecContext(context.Background(), `SELECT pg_advisory_unlock($1)`, schemaMigrationLockKey)
		released <- err
	}()
	streams := map[string]io.Writer{}
	for _, table := range []string{"llm_records", "exploration_nodes", "activity", "side_question_requests"} {
		streams[table] = &bytes.Buffer{}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	started := time.Now()
	_, snapshotErr := database.SnapshotTaskArchiveV6(ctx, 1, streams)
	elapsed := time.Since(started)
	close(stop)
	if err := <-released; err != nil {
		t.Fatalf("release test migration lock: %v", err)
	}
	if !errors.Is(snapshotErr, context.DeadlineExceeded) {
		t.Fatalf("snapshot lock wait did not return its deadline: %v", snapshotErr)
	}
	if elapsed >= 250*time.Millisecond {
		t.Fatalf("50ms snapshot deadline waited for 400ms lock release: elapsed=%v", elapsed)
	}
	for table, writer := range streams {
		if length := writer.(*bytes.Buffer).Len(); length != 0 {
			t.Errorf("cancelled snapshot wrote %d bytes to %s", length, table)
		}
	}
	t.Logf("snapshot deadline=50ms lock fallback release=400ms actual=%v", elapsed)
}

func TestTaskArchiveMigrationContextAndLegacyHelper(t *testing.T) {
	database, err := Open(testDSN(t))
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	tx, err := database.Begin()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := coordinateWithSchemaMigrationContext(ctx, tx); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled migration coordination: %v", err)
	}
	tx.Rollback()
	tx, err = database.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if err := coordinateWithSchemaMigration(tx); err != nil {
		t.Fatalf("legacy migration coordination changed: %v", err)
	}
}
