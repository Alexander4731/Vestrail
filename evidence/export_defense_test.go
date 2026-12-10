package evidence

import (
	"bytes"
	"context"
	"errors"
	"github.com/Alexander4731/Vestrail/db"
	"math"
	"os"
	"path/filepath"
	"testing"
)

type defenseCountingReader struct{ n int64 }

func (r *defenseCountingReader) Read(p []byte) (int, error) {
	for i := range p {
		p[i] = 'x'
	}
	r.n += int64(len(p))
	return len(p), nil
}

type defenseCancelContext struct {
	context.Context
	checks int
}

func (c *defenseCancelContext) Err() error {
	c.checks++
	if c.checks >= 3 {
		return context.Canceled
	}
	return nil
}
func defenseAssertStageEmpty(t *testing.T, dir string) {
	t.Helper()
	entries, err := os.ReadDir(filepath.Join(dir, ".staging"))
	if err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("partial staging files remain: %v", entries)
	}
}
func TestWriteBodyRejectsOverlongStreamEarly(t *testing.T) {
	s := New(nil, nil, t.TempDir())
	r := &defenseCountingReader{}
	if _, err := s.writeBody(r, 4, ""); err == nil {
		t.Fatal("accepted overlong stream")
	}
	if r.n != 5 {
		t.Fatalf("read %d bytes; want length+1 = 5", r.n)
	}
	defenseAssertStageEmpty(t, s.Dir)
	for _, length := range []int64{-1, math.MaxInt64} {
		r := &defenseCountingReader{}
		if _, err := s.writeBody(r, length, ""); err == nil {
			t.Fatalf("accepted invalid length %d", length)
		}
		if r.n != 0 {
			t.Fatalf("read invalid-length stream: %d", r.n)
		}
	}
}
func TestCopySnapshotsCancelledAndCorruptNeverPublishes(t *testing.T) {
	for _, mode := range []string{"cancelled", "mid-copy-cancelled", "same-length-corrupt"} {
		t.Run(mode, func(t *testing.T) {
			s := New(nil, nil, t.TempDir())
			body := bytes.Repeat([]byte("evidence"), 65536)
			hash, err := s.writeBody(bytes.NewReader(body), int64(len(body)), "")
			if err != nil {
				t.Fatal(err)
			}
			snapshot := db.TrafficEvidenceSnapshot{ReqHash: hash, RespHash: hash, ReqLen: int64(len(body)), RespLen: int64(len(body))}
			var ctx context.Context = context.Background()
			if mode == "cancelled" {
				cancelled, cancel := context.WithCancel(ctx)
				cancel()
				ctx = cancelled
			}
			if mode == "mid-copy-cancelled" {
				ctx = &defenseCancelContext{Context: ctx}
			}
			if mode == "same-length-corrupt" {
				source, err := hashPath(s.Dir, hash)
				if err != nil {
					t.Fatal(err)
				}
				body[0] ^= 1
				if err := os.WriteFile(source, body, 0o600); err != nil {
					t.Fatal(err)
				}
			}
			dest := t.TempDir()
			err = s.copySnapshots(ctx, []db.TrafficEvidenceSnapshot{snapshot}, dest)
			if err == nil {
				t.Fatal("export unexpectedly succeeded")
			}
			if mode != "same-length-corrupt" && !errors.Is(err, context.Canceled) {
				t.Fatalf("got %v; want cancellation", err)
			}
			target, err := hashPath(dest, hash)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := os.Stat(target); !os.IsNotExist(err) {
				t.Fatalf("partial final body published: %v", err)
			}
			defenseAssertStageEmpty(t, dest)
		})
	}
}
func TestCopySnapshotsCompleteDuplicateAndEmptyBodies(t *testing.T) {
	for _, body := range [][]byte{nil, []byte("complete evidence body")} {
		s := New(nil, nil, t.TempDir())
		hash, err := s.writeBody(bytes.NewReader(body), int64(len(body)), "")
		if err != nil {
			t.Fatal(err)
		}
		snapshot := db.TrafficEvidenceSnapshot{ReqHash: hash, RespHash: hash, ReqLen: int64(len(body)), RespLen: int64(len(body))}
		dest := t.TempDir()
		if err := s.copySnapshots(context.Background(), []db.TrafficEvidenceSnapshot{snapshot, snapshot}, dest); err != nil {
			t.Fatal(err)
		}
		target, err := hashPath(dest, hash)
		if err != nil {
			t.Fatal(err)
		}
		got, err := os.ReadFile(target)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, body) {
			t.Fatalf("export changed evidence: got %q", got)
		}
		if err := verifyFile(context.Background(), target, hash, int64(len(body))); err != nil {
			t.Fatal(err)
		}
		defenseAssertStageEmpty(t, dest)
	}
}

func TestCopySnapshotsRejectsConflictingDuplicateLength(t *testing.T) {
	s := New(nil, nil, t.TempDir())
	body := []byte("duplicate evidence")
	hash, err := s.writeBody(bytes.NewReader(body), int64(len(body)), "")
	if err != nil {
		t.Fatal(err)
	}
	snapshot := db.TrafficEvidenceSnapshot{ReqHash: hash, RespHash: hash, ReqLen: int64(len(body)), RespLen: int64(len(body)) + 1}
	if err := s.copySnapshots(context.Background(), []db.TrafficEvidenceSnapshot{snapshot}, t.TempDir()); err == nil {
		t.Fatal("accepted conflicting lengths for duplicate evidence")
	}
}
