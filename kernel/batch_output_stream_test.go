package kernel

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
)

func TestCompactBatchOutputToPreservesOversizedRecords(t *testing.T) {
	raw := strings.Repeat("x", maxCompactBatchLine+128) + "\n" + strings.Repeat("y", maxCompactBatchLine+1)
	var output bytes.Buffer
	merged, err := CompactBatchOutputTo(&output, strings.NewReader(raw))
	if err != nil || merged || output.String() != raw {
		t.Fatalf("merged=%v err=%v bytes=%d want=%d", merged, err, output.Len(), len(raw))
	}
}
func TestCompactBatchOutputToMatchesStringOutput(t *testing.T) {
	for _, raw := range []string{"", "hello\nworld", "hello\n", "{\"schema\":\"" + BatchSchemaV1 + "\",\"unknown\":true}\n", "  not json\n\nlast"} {
		want, wantMerged := CompactBatchOutput(raw)
		var got bytes.Buffer
		merged, err := CompactBatchOutputTo(&got, strings.NewReader(raw))
		if err != nil || merged != wantMerged || got.String() != want {
			t.Fatalf("raw=%q merged=%v want=%v err=%v got=%q want=%q", raw, merged, wantMerged, err, got.String(), want)
		}
	}
}

type compactErrorReader struct{ err error }

func (r compactErrorReader) Read([]byte) (int, error) { return 0, r.err }

type compactErrorWriter struct{ err error }

func (w compactErrorWriter) Write([]byte) (int, error) { return 0, w.err }

type compactShortWriter struct{}

func (compactShortWriter) Write(p []byte) (int, error) { return len(p) - 1, nil }
func TestCompactBatchOutputToPropagatesIOErrors(t *testing.T) {
	sentinel := errors.New("stream failure")
	if _, err := CompactBatchOutputTo(io.Discard, compactErrorReader{sentinel}); !errors.Is(err, sentinel) {
		t.Fatalf("read error=%v", err)
	}
	if _, err := CompactBatchOutputTo(compactErrorWriter{sentinel}, strings.NewReader("hello\n")); !errors.Is(err, sentinel) {
		t.Fatalf("write error=%v", err)
	}
	if _, err := CompactBatchOutputTo(compactShortWriter{}, strings.NewReader("hello\n")); !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("short write=%v", err)
	}
}
func TestCompactBatchOutputToPreservesCompleteCoverage(t *testing.T) {
	var raw strings.Builder
	for i := int64(1); i <= 500; i++ {
		batch := EvidenceBatch{Schema: BatchSchemaV1, BatchKey: fmt.Sprint(i), Scope: "fixture ports 1-500", Target: "example.test", Method: "tcp", RangeStart: i, RangeEnd: i, Attempted: 1, UniqueCovered: 1, Valid: true, PreconditionOK: true}
		data, err := json.Marshal(batch)
		if err != nil {
			t.Fatal(err)
		}
		raw.Write(data)
		raw.WriteByte('\n')
	}
	want, wantMerged := CompactBatchOutput(raw.String())
	var got bytes.Buffer
	merged, err := CompactBatchOutputTo(&got, strings.NewReader(raw.String()))
	if err != nil || !merged || merged != wantMerged || got.String() != want {
		t.Fatalf("merged=%v want=%v err=%v got=%q want=%q", merged, wantMerged, err, got.String(), want)
	}
	var summary EvidenceBatch
	if err := json.Unmarshal(bytes.TrimSpace(got.Bytes()), &summary); err != nil {
		t.Fatal(err)
	}
	if summary.RangeStart != 1 || summary.RangeEnd != 500 || summary.UniqueCovered != 500 || summary.Positive != 0 {
		t.Fatalf("coverage lost: %+v", summary)
	}
	mixed := "diagnostic before\n" + raw.String() + "not-json\n" + raw.String() + "trailing diagnostic"
	got.Reset()
	want, wantMerged = CompactBatchOutput(mixed)
	merged, err = CompactBatchOutputTo(&got, strings.NewReader(mixed))
	if err != nil || merged != wantMerged || got.String() != want {
		t.Fatalf("mixed output mismatch merged=%v want=%v err=%v", merged, wantMerged, err)
	}
}
