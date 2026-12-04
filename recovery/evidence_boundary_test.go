package recovery

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Alexander4731/Vestrail/db"
	"github.com/Autumn-27/norma/llm"
)

func TestRecoveryArtifactDigestMatchesInspectedContent(t *testing.T) {
	for _, testCase := range []struct {
		name, content string
		truncated     bool
	}{
		{name: "small-full-file", content: "test fixture completed"},
		{name: "exact-limit-full-file", content: strings.Repeat("a", 8192)},
		{name: "oversized-prefix", content: strings.Repeat("a", 8192) + "not inspected", truncated: true},
		{name: "utf8-prefix", content: strings.Repeat("中", 3000), truncated: true},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, "result.txt"), []byte(testCase.content), 0600); err != nil {
				t.Fatal(err)
			}
			calls := 0
			complete := func(_ context.Context, req llm.CompletionRequest) (llm.Message, string, llm.Usage, error) {
				calls++
				text := `{"execution_id":1,"evidence_version":1,"effect_state":"indeterminate","decision":"inspect","reason":"inspect bounded artifact","checks":["result.txt"]}`
				if calls == 2 {
					text = `{"execution_id":1,"evidence_version":1,"effect_state":"indeterminate","decision":"replan","reason":"retain uncertain execution state","evidence_ids":["file-1"]}`
				}
				return llm.Message{Content: []llm.ContentBlock{llm.TextBlock(text)}}, "end_turn", llm.Usage{}, nil
			}
			_, evidence, err := Review(t.Context(), complete, dir, "test fixture", db.ExecutionRecord{ID: 1, EvidenceVersion: 1, Process: json.RawMessage(`{}`)})
			if err != nil || len(evidence) != 2 {
				t.Fatalf("review evidence: %+v, %v", evidence, err)
			}
			item := evidence[1]
			wantDigest := fmt.Sprintf("%x", sha256.Sum256([]byte(item.Content)))
			if item.SHA256 != wantDigest || item.Truncated != testCase.truncated {
				t.Fatalf("hash must match retained content: digest=%s want=%s bytes=%d truncated=%v", item.SHA256, wantDigest, len(item.Content), item.Truncated)
			}
			raw, err := json.Marshal(item)
			if err != nil {
				t.Fatal(err)
			}
			var fields map[string]any
			if err := json.Unmarshal(raw, &fields); err != nil {
				t.Fatal(err)
			}
			wantScope := "full"
			if testCase.truncated {
				wantScope = "prefix"
			}
			if fields["hash_scope"] != wantScope || fields["hash_bytes"] != float64(len(item.Content)) {
				t.Fatalf("digest scope must be explicit: %s", raw)
			}
		})
	}
}

func TestRecoveryDoesNotInspectAfterCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	calls := 0
	complete := func(context.Context, llm.CompletionRequest) (llm.Message, string, llm.Usage, error) {
		calls++
		cancel()
		text := `{"execution_id":1,"evidence_version":1,"effect_state":"indeterminate","decision":"inspect","reason":"inspect bounded artifact","checks":["missing.txt"]}`
		return llm.Message{Content: []llm.ContentBlock{llm.TextBlock(text)}}, "end_turn", llm.Usage{}, nil
	}
	_, _, err := Review(ctx, complete, t.TempDir(), "test fixture", db.ExecutionRecord{ID: 1, EvidenceVersion: 1, Process: json.RawMessage(`{}`)})
	if !errors.Is(err, context.Canceled) || calls != 1 {
		t.Fatalf("cancelled inspection continued: calls=%d err=%v", calls, err)
	}
}
