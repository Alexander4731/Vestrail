package agent

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/Alexander4731/Vestrail/kernel"
	"github.com/Autumn-27/norma/agentcore"
	"github.com/Autumn-27/norma/llm"
	"github.com/Autumn-27/norma/permission"
	"github.com/Autumn-27/norma/tool"
)

func TestFinishWorkRawDecoderThroughAssemblyAndHarness(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		t.Run(map[bool]string{false: "object", true: "legacy path"}[legacy], func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "evidence.txt")
			if err := os.WriteFile(path, []byte("saved fixture"), 0600); err != nil {
				t.Fatal(err)
			}
			var ref any = map[string]any{"path": path, "provenance": "source_code"}
			if legacy {
				ref = path
			}
			raw, _ := json.Marshal(map[string]any{"delivery_status": "partial_checkpoint", "summary": "fixture saved", "checkpoint": map[string]any{"valid_artifacts": []any{ref}}})
			database := testDB(t)
			defer database.Close()
			exp, err := database.CreateExploration(t.Name(), "fixture")
			if err != nil {
				t.Fatal(err)
			}
			defer database.Exec(`DELETE FROM explorations WHERE id=$1`, exp)
			ts := NewToolSet(database.Exploration(exp), "worker")
			ts.SetExecutionContract(filepath.Dir(path), kernel.IntentContract{})
			tools, _, cleanup := AugmentTools(t.Context(), "worker", []tool.CoreTool{DecorateTool(ts.finishWork(), "", nil)})
			defer cleanup()
			provider := captureUsageProvider{stream: func(_ context.Context, yield func(llm.StreamEvent, error) bool) {
				for _, event := range []llm.StreamEvent{{Type: llm.SEToolUseStart, ToolID: "finish", ToolName: "finish_work"}, {Type: llm.SEToolInputJSON, Text: string(raw)}, {Type: llm.SEMessageDelta, StopReason: "tool_use"}, {Type: llm.SEMessageStop}} {
					if !yield(event, nil) {
						return
					}
				}
			}}
			_, _, err = captureRun(t.Context(), agentcore.Options{Provider: provider, Tools: tools, PermissionMode: permission.ModeBypass, MaxTurns: 1}, "finish", nil)
			if err != nil {
				t.Fatal(err)
			}
			writes := ts.Writes()
			if !writes.DeliveryFinalized || writes.Checkpoint == nil || len(writes.Checkpoint.ValidArtifacts) != 1 {
				t.Fatalf("decoder unreachable: %+v", writes)
			}
		})
	}
}
