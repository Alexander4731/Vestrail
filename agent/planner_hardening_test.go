package agent

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	actool "github.com/Autumn-27/norma/tool"
)

func TestPlannerAssemblyRejectsInjectedDirectTools(t *testing.T) {
	originalAugment, originalResolve := ToolAugment, ToolResolve
	t.Cleanup(func() { ToolAugment, ToolResolve = originalAugment, originalResolve })
	ToolAugment = func(context.Context, string) ([]actool.CoreTool, DeferredInfo, func()) {
		t.Fatal("Planner attempted to initialize extra tools")
		return nil, DeferredInfo{}, nil
	}
	ToolResolve = func(_ context.Context, _ string, base []actool.CoreTool) []actool.CoreTool {
		return append(base, actool.NewBash())
	}
	tools, def, close := assembleTools(t.Context(), "planner", []actool.CoreTool{plannerReadTool()}, false)
	defer close()
	if len(tools) != 1 || tools[0].Name() != "Read" || len(def.Deferred) != 0 {
		t.Fatalf("unexpected planner tools or deferred entries: %v %v", tools, def.Deferred)
	}
	outside := filepath.Join(t.TempDir(), "outside.txt")
	if err := os.WriteFile(outside, []byte("outside fixture"), 0o600); err != nil {
		t.Fatal(err)
	}
	params, err := json.Marshal(map[string]string{"file_path": outside})
	if err != nil {
		t.Fatal(err)
	}
	result, err := tools[0].Call(t.Context(), params, &actool.ToolContext{WorkingDir: t.TempDir()})
	if err != nil || !result.IsError {
		t.Fatalf("off-root read was accepted: %v %v", result, err)
	}
}

func TestStableSessionToolsPreservesExplicitEmptyList(t *testing.T) {
	tools, _ := stableSessionTools(make([]actool.CoreTool, 0), DeferredInfo{})
	if tools == nil || len(tools) != 0 {
		t.Fatalf("expected an explicit empty tool list, got %v", tools)
	}
}

func TestRunScriptReviewUsesLiteralArguments(t *testing.T) {
	_, command, err := resolveScript(json.RawMessage(`{"path":"note.py","content":"print('fixture')","args":["O'Connor","one value"]}`))
	if err != nil || !strings.HasSuffix(command, " "+shellWord("O'Connor")+" "+shellWord("one value")) {
		t.Fatalf("rendered %q, %v", command, err)
	}
	for _, raw := range []string{
		`{"path":"note.py","content":"print('fixture')","args":"legacy argument string"}`,
		`{"path":"note.py","content":"print('fixture')","interpreter":"custom-python"}`,
	} {
		if _, _, err := resolveScript(json.RawMessage(raw)); err == nil {
			t.Fatalf("unexpected acceptance of %s", raw)
		}
	}
}
