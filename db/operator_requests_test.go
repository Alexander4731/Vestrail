package db

import (
	"bytes"
	"encoding/base64"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Alexander4731/Vestrail/notify"
)

func TestOperatorNoticeBypassesDigestWindowAndHonorsLease(t *testing.T) {
	d := notifyTestDB(t)
	channel := newTestChannel(t, d, notify.KindBrowser, NotifyModeDigest, `{}`)
	id := addTestEvent(t, d, notify.EventOperatorInputRequired, 0, notify.Snapshot{Name: "fixture", TaskID: 1, RequestID: 1})
	if _, err := d.Exec(`INSERT INTO notification_deliveries(event_id,channel_id) VALUES($1,$2)`, id, channel.ID); err != nil {
		t.Fatal(err)
	}
	if due, err := d.OperatorDeliveryDue(t.Context(), channel.ID); err != nil || !due {
		t.Fatalf("urgent=%v err=%v", due, err)
	}
	if due, err := d.DigestBatchDue(t.Context(), channel.ID, time.Hour); err != nil || due {
		t.Fatalf("digest=%v err=%v", due, err)
	}
	if rows, err := d.ClaimDigestBatch(t.Context(), channel.ID, 10, time.Minute); err != nil || len(rows) != 0 {
		t.Fatalf("digest stole urgent request: %v %v", rows, err)
	}
	rows, err := d.ClaimOperatorDeliveries(t.Context(), channel.ID, 1, time.Minute)
	if err != nil || len(rows) != 1 || rows[0].EventID != id {
		t.Fatalf("urgent rows=%v err=%v", rows, err)
	}
	if rows, err := d.ClaimOperatorDeliveries(t.Context(), channel.ID, 1, time.Minute); err != nil || len(rows) != 0 {
		t.Fatalf("duplicate claim=%v %v", rows, err)
	}
}

func TestOperatorPauseReasonSurvivesReloadAndManualPauseClearsIt(t *testing.T) {
	d, task, _, _, _ := operatorFixture(t)
	if err := d.SetPaused(task.ID, true, "等待操作员处理任务级求助"); err != nil {
		t.Fatal(err)
	}
	reloaded, err := d.GetTask(task.ID)
	if err != nil || reloaded.PauseReason != "等待操作员处理任务级求助" {
		t.Fatalf("reload=%+v %v", reloaded, err)
	}
	if err := d.SetPaused(task.ID, true); err != nil {
		t.Fatal(err)
	}
	reloaded, err = d.GetTask(task.ID)
	if err != nil || reloaded.PauseReason != "" {
		t.Fatalf("manual=%+v %v", reloaded, err)
	}
}

func operatorFixture(t *testing.T) (*DB, *Task, *ExplorationStore, int64, int64) {
	t.Helper()
	d, err := Open(testDSN(t))
	if err != nil {
		t.Fatal(err)
	}
	task, err := d.CreateTask("operator fixture", "local fixture", nil, 0, 0)
	if err != nil {
		d.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d.DeleteTask(task.ID); d.Close() })
	s := d.Exploration(task.ExplorationID)
	id, err := s.AddIntent(map[string]any{"summary": "blocked fixture"}, 1, nil, "fixture")
	if err != nil {
		t.Fatal(err)
	}
	sibling, err := s.AddIntent(map[string]any{"summary": "sibling fixture"}, 1, nil, "fixture")
	if err != nil {
		t.Fatal(err)
	}
	if err = s.SetNodeState(sibling, "running"); err != nil {
		t.Fatal(err)
	}
	return d, task, s, id, sibling
}

func TestOperatorRequestConcurrentDedupAndIsolatedResume(t *testing.T) {
	d, task, s, id, sibling := operatorFixture(t)
	request := OperatorRequest{IntentID: &id, Category: "network_unreachable", Severity: "blocking_intent", Scope: "fixture.example", Title: "network fixture", Detail: "restore network"}
	var wg sync.WaitGroup
	var created atomic.Int32
	ids := make(chan int64, 5)
	for range 5 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			item, fresh, err := d.CreateOperatorRequest(t.Context(), task.ID, request)
			if err != nil {
				t.Error(err)
				return
			}
			if fresh {
				created.Add(1)
			}
			ids <- item.ID
		}()
	}
	wg.Wait()
	close(ids)
	var requestID int64
	for got := range ids {
		if requestID == 0 {
			requestID = got
		}
		if got != requestID {
			t.Fatal("dedup created multiple IDs")
		}
	}
	if created.Load() != 1 {
		t.Fatalf("created=%d", created.Load())
	}
	blocked, err := s.GetNode(id)
	if err != nil || blocked.State != "paused" || blocked.BlockedReason != IntentBlockedOperator {
		t.Fatalf("blocked=%+v %v", blocked, err)
	}
	other, err := s.GetNode(sibling)
	if err != nil || other.State != "running" {
		t.Fatalf("sibling=%+v %v", other, err)
	}
	var notices int
	if err := d.QueryRow(`SELECT count(*) FROM notification_events WHERE kind='operator_input_required' AND snapshot->>'request_id'=$1`, fmt.Sprint(requestID)).Scan(&notices); err != nil || notices != 1 {
		t.Fatalf("notices=%d err=%v", notices, err)
	}
	if _, err := d.ResolveOperatorRequest(t.Context(), task.ID, requestID, nil, false); err != nil {
		t.Fatal(err)
	}
	blocked, err = s.GetNode(id)
	if err != nil || blocked.State != "open" || blocked.BlockedReason != "" {
		t.Fatalf("resume=%+v %v", blocked, err)
	}
	if _, err := d.ResolveOperatorRequest(t.Context(), task.ID, requestID, nil, false); err != ErrOperatorRequestConflict {
		t.Fatalf("repeat resolve=%v", err)
	}
}

func TestOperatorRequestWaitsForAllBlockers(t *testing.T) {
	d, task, s, id, _ := operatorFixture(t)
	base := OperatorRequest{IntentID: &id, Category: "env_missing", Severity: "blocking_intent", Title: "environment", Detail: "fixture"}
	first, _, err := d.CreateOperatorRequest(t.Context(), task.ID, base)
	if err != nil {
		t.Fatal(err)
	}
	base.Category = "network_unreachable"
	second, _, err := d.CreateOperatorRequest(t.Context(), task.ID, base)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = d.ResolveOperatorRequest(t.Context(), task.ID, first.ID, nil, false); err != nil {
		t.Fatal(err)
	}
	node, _ := s.GetNode(id)
	if node.State != "paused" {
		t.Fatalf("premature resume=%s", node.State)
	}
	if _, err = d.ResolveOperatorRequest(t.Context(), task.ID, second.ID, nil, true); err != nil {
		t.Fatal(err)
	}
	node, _ = s.GetNode(id)
	if node.State != "open" {
		t.Fatalf("resume=%s", node.State)
	}
}

func TestOperatorRequestVaultEncryptsAndScopesValues(t *testing.T) {
	d, task, _, id, _ := operatorFixture(t)
	t.Setenv(ConfigMasterKeyEnv, base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{7}, 32)))
	cipher, err := loadConfigCipher()
	if err != nil {
		t.Fatal(err)
	}
	d.configCipher = cipher
	r, _, err := d.CreateOperatorRequest(t.Context(), task.ID, OperatorRequest{IntentID: &id, Category: "auth_required", Severity: "blocking_intent", Scope: "fixture.example", Title: "session missing", RequiredFields: []OperatorField{{Name: "cookie", Label: "Cookie", Type: "cookie", Required: true}}})
	if err != nil {
		t.Fatal(err)
	}
	const value = "session=private-operator-fixture"
	resolved, err := d.ResolveOperatorRequest(t.Context(), task.ID, r.ID, map[string]string{"cookie": value}, false)
	if err != nil {
		t.Fatal(err)
	}
	var sealed string
	if err = d.QueryRow(`SELECT sealed_values FROM operator_request_vault WHERE request_id=$1`, r.ID).Scan(&sealed); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(sealed, value) || !strings.HasPrefix(sealed, secretPrefix) || strings.Contains(string(resolved.Resolution), value) {
		t.Fatal("plaintext leaked from vault")
	}
	values, err := d.OperatorValues(t.Context(), task.ID, r.ID)
	if err != nil || values["cookie"] != value {
		t.Fatalf("vault roundtrip failed %v", err)
	}
	if _, err = d.OperatorValues(t.Context(), task.ID+1, r.ID); err == nil {
		t.Fatal("cross-task vault read accepted")
	}
	if _, err = d.openConfigText(fmt.Sprintf("operator_request:%d:%d", task.ID, r.ID+1), sealed); err == nil {
		t.Fatal("vault ciphertext accepted with wrong AAD")
	}
}

func TestOperatorRequestRejectsPlaintextVaultFallback(t *testing.T) {
	d, task, _, id, _ := operatorFixture(t)
	d.configCipher = nil
	r, _, err := d.CreateOperatorRequest(t.Context(), task.ID, OperatorRequest{IntentID: &id, Category: "auth_required", Severity: "blocking_intent", Scope: "fixture.example", Title: "missing session", RequiredFields: []OperatorField{{Name: "cookie", Label: "Cookie", Type: "cookie"}}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = d.ResolveOperatorRequest(t.Context(), task.ID, r.ID, map[string]string{"cookie": "private fixture"}, false); err == nil {
		t.Fatal("plaintext fallback accepted")
	}
	var status string
	_ = d.QueryRow(`SELECT status FROM operator_requests WHERE id=$1`, r.ID).Scan(&status)
	if status != "open" {
		t.Fatal("failed resolution changed request status")
	}
}

func TestOperatorRequestArchiveRoundTrip(t *testing.T) {
	d, task, _, id, _ := operatorFixture(t)
	r, _, err := d.CreateOperatorRequest(t.Context(), task.ID, OperatorRequest{IntentID: &id, Category: "env_missing", Severity: "blocking_intent", Title: "missing fixture"})
	if err != nil {
		t.Fatal(err)
	}
	if err = d.SetPaused(task.ID, true); err != nil {
		t.Fatal(err)
	}
	archive, err := d.QueueTaskArchive(task.ID)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = d.Exec(`DELETE FROM task_archives WHERE id=$1`, archive.ID) })
	if _, err = d.ClaimTaskArchiveJob(t.Context()); err != nil {
		t.Fatal(err)
	}
	snapshot, err := d.SnapshotTaskArchive(task.ID)
	if err != nil {
		t.Fatal(err)
	}
	if snapshot.DataCounts["operator_requests"] != 1 || snapshot.DataCounts["operator_request_intents"] != 1 {
		t.Fatalf("archive counts=%v", snapshot.DataCounts)
	}
	if err = d.CompleteTaskArchive(archive.ID, snapshot, "fixture.tar.zst", "fixture", 1, 1); err != nil {
		t.Fatal(err)
	}
	var remaining int
	_ = d.QueryRow(`SELECT count(*) FROM operator_requests WHERE task_id=$1`, task.ID).Scan(&remaining)
	if remaining != 0 {
		t.Fatal("operator requests survived compaction")
	}
	if _, err = d.QueueTaskArchiveRestore(archive.ID); err != nil {
		t.Fatal(err)
	}
	if _, err = d.ClaimTaskArchiveJob(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err = d.RestoreTaskArchive(archive.ID, snapshot, 0); err != nil {
		t.Fatal(err)
	}
	if err = d.CompleteTaskArchiveRestore(archive.ID); err != nil {
		t.Fatal(err)
	}
	items, err := d.ListOperatorRequests(t.Context(), task.ID)
	if err != nil || len(items) != 1 || items[0].ID != r.ID {
		t.Fatalf("restored requests=%v error=%v", items, err)
	}
	if _, err = d.ResolveOperatorRequest(t.Context(), task.ID, r.ID, nil, false); err != nil {
		t.Fatal(err)
	}
	var notices int
	_ = d.QueryRow(`SELECT count(*) FROM notification_events WHERE kind='operator_input_required' AND snapshot->>'request_id'=$1`, fmt.Sprint(r.ID)).Scan(&notices)
	if notices != 1 {
		t.Fatalf("restore replayed notices: %d", notices)
	}
}
