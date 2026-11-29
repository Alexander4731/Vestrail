package agent

import (
	"encoding/json"
	"fmt"
	"github.com/Alexander4731/Vestrail/db"
	"github.com/Autumn-27/norma/llm"
	actool "github.com/Autumn-27/norma/tool"
	"github.com/Autumn-27/norma/transcript"
	"strings"
	"testing"
)

func TestRegressionFinishWorkLegacyArtifactsReachDecoder(t *testing.T) {
	d, store, _ := waveGraph(t)
	_ = d
	dir := t.TempDir()
	ts := NewToolSet(store, "worker")
	ts.artifactDir = dir
	base := ts.finishWork()
	tool := DecorateTool(base, "", nil)
	raw, ok := tool.(interface{ AcceptsRawInput() bool })
	if !ok || !raw.AcceptsRawInput() {
		t.Fatalf("decorated finish_work lost AcceptsRawInput()")
	}
	cp, _ := tool.InputSchema()["properties"].(map[string]any)["checkpoint"].(map[string]any)
	va, _ := cp["properties"].(map[string]any)["valid_artifacts"].(map[string]any)
	items, _ := va["items"].(map[string]any)
	if items["type"] != "object" {
		t.Fatalf("wire schema items.type must be pure Draft-07 'object' for Gemini/OpenAI compatibility, got %#v", items["type"])
	}
	res, err := tool.Call(t.Context(), json.RawMessage(`{"delivery_status":"partial_checkpoint","summary":"fixture","checkpoint":{"valid_artifacts":["missing.txt"]}}`), &actool.ToolContext{WorkingDir: dir})
	if err != nil || res.IsError {
		t.Fatalf("expected legacy string artifact in partial_checkpoint to reach decoder and settle cleanly: err=%v res=%s", err, res.Flatten())
	}
}

func TestRegressionAuthMatrixAndDiffVerifyEnforceAssetGateWithoutProxy(t *testing.T) {
	d, store, taskID := waveGraph(t)
	ts := NewToolSet(store, "worker")
	ts.SetAssetStore(d.Assets(), d.Assets().Companies())
	ts.taskID = taskID
	// Default seeded asset_intercept_rules block *.gov.cn even when proxyAddr is empty.
	replay := ts.authMatrixReplayTool(nil)
	res, err := replay.Call(t.Context(), json.RawMessage(`{"url":"https://portal.gov.cn/api/me","baseline_role":"anonymous","compare_roles":["anonymous"]}`), &actool.ToolContext{})
	if err != nil || !res.IsError || !strings.Contains(res.Flatten(), "资产禁测边界拦截") {
		t.Fatalf("expected auth_matrix_replay to block prohibited gov.cn domain before dialing: err=%v res=%s", err, res.Flatten())
	}
	diff := ts.httpDiffVerifyTool(nil)
	res2, err2 := diff.Call(t.Context(), json.RawMessage(`{"mode":"boolean_pair","url_a":"https://portal.gov.cn/a?id=1","url_b":"https://portal.gov.cn/a?id=2"}`), &actool.ToolContext{})
	if err2 != nil || !res2.IsError || !strings.Contains(res2.Flatten(), "资产禁测边界拦截") {
		t.Fatalf("expected http_diff_verify to block prohibited gov.cn domain before dialing: err=%v res=%s", err2, res2.Flatten())
	}
}

func TestRegressionPlannerAcknowledgesOnlySentNodeNamespace(t *testing.T) {
	previous := map[int64]int{1: 1, 99: 1}
	current := map[int64]int{1: 2, 2: 1, 3: 1}
	input := map[string]any{"changed_nodes": []map[string]any{{"id": int64(1)}}, "omitted_changed_node_ids": []int64{2},
		"related_tasks": []map[string]any{{"id": int64(2)}}, "coverage": map[string]any{"id": int64(3)}}
	ack := acknowledgePlannerNodes(previous, current, input)
	if len(ack) != 1 || ack[1] != 2 {
		t.Fatalf("acknowledged unseen or foreign IDs: %+v", ack)
	}
}

func TestRegressionPlannerPagesOmittedChangesWithoutAcknowledgingThem(t *testing.T) {
	_, store, _ := waveGraph(t)
	current := map[int64]int{}
	for i := range 60 {
		id, err := store.AddNode(db.KindFact, map[string]any{"summary": fmt.Sprintf("delta fact %d", i)}, 1, "confirmed", "fixture", nil)
		if err != nil {
			t.Fatal(err)
		}
		current[id] = 1
	}
	tools := NewToolSet(store, "planner")
	first, err := tools.plannerDeltaData(nil, current, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	ack := acknowledgePlannerNodes(nil, current, first)
	if len(ack) != 45 {
		t.Fatalf("first page acknowledged %d nodes, want 45", len(ack))
	}
	second, err := tools.plannerDeltaData(ack, current, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if second["changed_total"] != 15 {
		t.Fatalf("omitted facts lost from next input: %+v", second)
	}
	ack = acknowledgePlannerNodes(ack, current, second)
	if len(ack) != 60 {
		t.Fatalf("second page acknowledged %d cumulative nodes, want 60", len(ack))
	}
}

func TestRegressionPlannerDoesNotAcknowledgeUnseenConcurrentFact(t *testing.T) {
	t.Setenv("VESTRAIL_OPT_STICKY_PLANNER", "1")
	_, store, taskID := waveGraph(t)
	provider := &waveProvider{}
	planner := NewPlanner(provider, "fixture", t.TempDir(), transcript.NewStore(t.TempDir()), 200000, 5)
	defer planner.Close()
	waveIntent(t, store, map[string]any{"summary": "active fixture"})
	var factID int64
	provider.run = func(req llm.CompletionRequest, call int) []llm.StreamEvent {
		if call == 1 {
			var err error
			factID, err = store.AddNode(db.KindFact, map[string]any{"summary": "unseen-during-plan-fixture"}, 1, "confirmed", "fixture", nil)
			if err != nil {
				t.Fatal(err)
			}
		}
		return []llm.StreamEvent{{Type: llm.SEMessageStart}, {Type: llm.SETextDelta, Text: "fixture complete"}, {Type: llm.SEMessageDelta, StopReason: "end_turn"}}
	}
	for range 2 {
		if _, _, err := planner.Plan(t.Context(), taskID, nil, store, "same goal", nil, nil); err != nil {
			t.Fatal(err)
		}
	}
	req := provider.requests[len(provider.requests)-1]
	delta := req.Messages[len(req.Messages)-1].Text()
	if !strings.Contains(delta, fmt.Sprintf(`"id":%d`, factID)) {
		t.Fatalf("concurrent fact %d absent from next incremental input: %s", factID, delta)
	}
}
