package verification

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/Alexander4731/Vestrail/db"
	"github.com/Alexander4731/Vestrail/kernel"
	"github.com/Alexander4731/Vestrail/traffic"
	actool "github.com/Autumn-27/norma/tool"
)

func TestHSTSPredicateBoundaries(t *testing.T) {
	for _, tc := range []struct{ name, header, principal, url, request, outcome string }{
		{"valid", "Strict-Transport-Security: max-age=31536000; includeSubDomains", "anonymous", "https://fixture.invalid/", "", "reported_no_issue"},
		{"missing", "", "anonymous", "https://fixture.invalid/", "", "finding"},
		{"zero", "Strict-Transport-Security: max-age=0", "anonymous", "https://fixture.invalid/", "", "finding"},
		{"duplicates", "Strict-Transport-Security: max-age=1\nStrict-Transport-Security: max-age=0", "anonymous", "https://fixture.invalid/", "", ""},
		{"malformed", "Strict-Transport-Security: max-age=-1", "anonymous", "https://fixture.invalid/", "", ""},
		{"unclosed quote", "Strict-Transport-Security: max-age=\"123", "anonymous", "https://fixture.invalid/", "", ""},
		{"wrong target", "Strict-Transport-Security: max-age=1", "anonymous", "https://other.invalid/", "", ""},
		{"plain HTTP", "Strict-Transport-Security: max-age=1", "anonymous", "http://fixture.invalid/", "", ""},
		{"wrong identity", "Strict-Transport-Security: max-age=1", "admin", "https://fixture.invalid/", "", ""},
		{"cookie", "Strict-Transport-Security: max-age=1", "anonymous", "https://fixture.invalid/", "Cookie: session=fixture\n", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out, reason := observeHSTS(db.CoverageCheckSpec{TargetRef: "https://fixture.invalid", PrincipalRef: tc.principal}, traffic.EvidenceExchange{URL: tc.url, Status: 200, ReqHead: "GET / HTTP/1.1\nHost: fixture.invalid\n" + tc.request, RespHead: "HTTP/1.1 200 OK\n" + tc.header + "\n"})
			if out != tc.outcome || reason == "" {
				t.Fatalf("outcome=%s reason=%s", out, reason)
			}
		})
	}
}

func TestCoverageMachineObservationThroughTrafficToolAndSettlement(t *testing.T) {
	s, _ := fixture(t)
	pg := s.Store.DB
	task, err := pg.CreateTask(t.Name(), "local captured fixture", nil, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer pg.DeleteTask(task.ID)
	tr, err := traffic.Open(t.TempDir(), "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer tr.Close()
	s.Store.Traffic = tr
	_, err = tr.DB().Exec(`INSERT INTO exchanges(id,ts,host,method,url_template,url,status,content_type,req_len,resp_len,path) VALUES('hsts',1,'fixture.invalid','GET','/','https://fixture.invalid/',200,'text/plain',0,2,'')`)
	if err != nil {
		t.Fatal(err)
	}
	_, err = tr.DB().Exec(`INSERT INTO exchange_bodies(id,req_head,req_body,resp_head,resp_body) VALUES('hsts',?,?,?,?)`, "GET / HTTP/1.1\nHost: fixture.invalid\n", []byte{}, "HTTP 200\nStrict-Transport-Security: max-age=123\nContent-Length: 2\n", []byte("ok"))
	if err != nil {
		t.Fatal(err)
	}
	plan, err := pg.CreateCoveragePlan(t.Context(), task.ID, "human:test", db.CoveragePlanInput{RequestKey: "plan", Checks: []db.CoverageCheckSpec{{TargetRef: "https://fixture.invalid", PrincipalRef: "anonymous", Category: "transport", TestID: "https-hsts-v1", PreconditionVersion: 1}}})
	if err != nil {
		t.Fatal(err)
	}
	ledger, err := pg.CoverageLedger(t.Context(), task.ID, plan.ID, 0)
	if err != nil {
		t.Fatal(err)
	}
	checkID := ledger.Items[0].ID
	store := pg.Exploration(task.ExplorationID)
	intent, err := store.AddIntent(map[string]any{"summary": "saved response", "coverage_check_ids": []int64{checkID}}, 5, nil, "planner")
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := store.ClaimIntent(intent, "worker"); err != nil || !ok {
		t.Fatal(err)
	}
	evidence, err := store.AddNode(db.KindFact, map[string]any{"summary": "captured HSTS"}, 0, "confirmed", "test", nil)
	if err != nil {
		t.Fatal(err)
	}
	audit := &db.InterceptAudit{RunID: "coverage-run", ToolUseID: "read", IntentID: intent, InputDigest: "fixture", EffectiveAction: "allow", ExecutionStatus: "awaiting_result"}
	rid, err := pg.CreateDecidedIntercept(0, 0, fmt.Sprint(task.ID), "worker", "traffic_get", []byte(`{"id":"hsts"}`), "allowed", "fixture", audit)
	if err != nil {
		t.Fatal(err)
	}
	ctx := actool.WithExecutionObserver(t.Context(), func(ctx context.Context, event actool.ExecutionEvent) error {
		if event.Kind == "prepared" {
			return pg.PrepareToolExecution(ctx, rid, "coverage-run", "read", "", true)
		}
		raw, _ := json.Marshal(event)
		return pg.StoreExecutionEvent(ctx, rid, event.Kind, event.Status, event.Output, false, raw)
	})
	for _, tool := range tr.Tools() {
		if tool.Name() == "traffic_get" {
			out, err := tool.Call(ctx, []byte(`{"id":"hsts"}`), &actool.ToolContext{ToolUseID: "read"})
			if err != nil || out.IsError {
				t.Fatal(out.Flatten(), err)
			}
		}
	}
	result := kernel.CoverageResult{CheckID: checkID, Outcome: "reported_no_issue", Reason: "reported", EvidenceNodeID: evidence, RunID: "coverage-run"}
	observation, reason, err := s.ObserveCoverage(t.Context(), task.ID, intent, result)
	if err != nil || observation == nil {
		t.Fatal(reason, err)
	}
	result.Observation = observation
	r := kernel.RunReceipt{TaskID: task.ID, ExplorationID: task.ExplorationID, IntentID: intent, SettledState: "done", DeliveryStatus: kernel.DeliveryComplete, CoverageCheckIDs: []int64{checkID}, CoverageResults: []kernel.CoverageResult{result}}
	if err = store.SettleIntent(t.Context(), intent, "done", "", r); err != nil {
		t.Fatal(err)
	}
	ledger, err = pg.CoverageLedger(t.Context(), task.ID, plan.ID, 0)
	if err != nil || ledger.Completed != 1 || !strings.Contains(ledger.Items[0].Reason, "本次 HTTPS") {
		t.Fatalf("no machine result %+v %v", ledger, err)
	}
	if err = pg.StoreExecutionEvent(t.Context(), rid, "returned", "succeeded", "changed", false, json.RawMessage(`{"output_complete":true}`)); err != nil {
		t.Fatal(err)
	}
	ledger, err = pg.CoverageLedger(t.Context(), task.ID, plan.ID, 0)
	if err != nil || ledger.Completed != 0 || !ledger.Items[0].EvidenceStale {
		t.Fatal("late receipt did not invalidate", err)
	}
}
