package traffic

import (
	"fmt"
	"testing"
)

func TestPassiveDeletionCommitRollbackAndScope(t *testing.T) {
	for _, action := range []string{"substring", "wildcard", "empty", "exact", "all", "rollback"} {
		t.Run(action, func(t *testing.T) {
			tr, _ := openTraffic(t)
			tr.passive.close()
			record := func(host, path string, consume bool) {
				tr.record(newFlow(host, "GET", path, nil, []byte("Traceback (most recent call last)"), withRespType("text/plain")))
				if consume {
					tr.passive.inspect(<-tr.passive.ch)
				}
			}
			record("keep.local", "/kept", true)
			// Evict old signals from the UI without evicting their dedup entries.
			for i := range maxPassiveSignals + 1 {
				record("remove.local", fmt.Sprintf("/debug/%d", i), true)
			}
			record("remove.local", "/pending", false)
			switch action {
			case "substring":
				if _, err := tr.DeleteHost("remove"); err != nil {
					t.Fatal(err)
				}
			case "wildcard":
				if _, err := tr.DeleteHost("rem_ve"); err != nil {
					t.Fatal(err)
				}
			case "empty":
				if _, err := tr.DeleteHost(""); err != nil {
					t.Fatal(err)
				}
			case "exact", "rollback":
				stage, err := tr.StageDeleteHostsExact([]string{"remove.local"})
				if err != nil {
					t.Fatal(err)
				}
				if action == "rollback" {
					err = stage.Rollback()
				} else {
					err = stage.Commit()
				}
				if err != nil {
					t.Fatal(err)
				}
			case "all":
				if _, _, err := tr.DeleteAll(); err != nil {
					t.Fatal(err)
				}
			}
			tr.passive.inspect(<-tr.passive.ch)
			var persisted, kept int
			if err := tr.DB().QueryRow(`SELECT count(*) FROM passive_signals WHERE host='remove.local'`).Scan(&persisted); err != nil {
				t.Fatal(err)
			}
			if err := tr.DB().QueryRow(`SELECT count(*) FROM passive_signals WHERE host='keep.local'`).Scan(&kept); err != nil {
				t.Fatal(err)
			}
			if action == "rollback" {
				if persisted != maxPassiveSignals+2 || kept != 1 {
					t.Fatalf("rollback lost evidence: %d %d", persisted, kept)
				}
				return
			}
			if persisted != 0 {
				t.Fatalf("deleted evidence reappeared: %d", persisted)
			}
			clearedAll := action == "all" || action == "empty"
			if clearedAll && kept != 0 || !clearedAll && kept != 1 {
				t.Fatalf("wrong scope: kept=%d", kept)
			}
			record("remove.local", "/debug/0", true)
			if got := tr.PassiveSignals([]string{"remove.local"}, 10); len(got) != 1 {
				t.Fatalf("evicted dedup entry was not reset: %+v", got)
			}
		})
	}
}

func TestBoundaryRegressionDeletedHostCanBeObservedAgain(t *testing.T) {
	tr, _ := openTraffic(t)
	// Stop the background consumer and use its normal inspect operation
	// synchronously, so this checks cache invalidation without timing assumptions.
	tr.passive.close()
	record := func() {
		tr.record(newFlow("review.local", "GET", "/app.js", nil, []byte(`const key="AKIAIOSFODNN7EXAMPLE";`), withRespType("application/javascript")))
		select {
		case sample := <-tr.passive.ch:
			tr.passive.inspect(sample)
		default:
			t.Fatal("record did not enqueue its passive sample")
		}
	}
	record()
	if len(tr.PassiveSignals([]string{"review.local"}, 10)) == 0 {
		t.Fatal("first capture has no signal")
	}
	if _, err := tr.DeleteHost("review.local"); err != nil {
		t.Fatal(err)
	}
	if len(tr.PassiveSignals([]string{"review.local"}, 10)) != 0 {
		t.Fatal("delete did not purge signal")
	}
	record()
	if len(tr.PassiveSignals([]string{"review.local"}, 10)) == 0 {
		t.Fatal("same evidence captured after DeleteHost is suppressed by stale dedup cache")
	}
}

func TestBoundaryRegressionQueuedSignalCannotReappearAfterDelete(t *testing.T) {
	tr, _ := openTraffic(t)
	tr.passive.close()
	tr.record(newFlow("review.local", "GET", "/app.js", nil, []byte(`const key="AKIAIOSFODNN7EXAMPLE";`), withRespType("application/javascript")))
	// The sample has been queued but its consumer has not processed it yet.
	if _, err := tr.DeleteHost("review.local"); err != nil {
		t.Fatal(err)
	}
	select {
	case sample := <-tr.passive.ch:
		tr.passive.inspect(sample)
	default:
		t.Fatal("expected pending sample")
	}
	var exchanges, signals int
	if err := tr.DB().QueryRow(`SELECT count(*) FROM exchanges`).Scan(&exchanges); err != nil {
		t.Fatal(err)
	}
	if err := tr.DB().QueryRow(`SELECT count(*) FROM passive_signals`).Scan(&signals); err != nil {
		t.Fatal(err)
	}
	if exchanges != 0 || signals != 0 || len(tr.PassiveSignals(nil, 10)) != 0 {
		t.Fatalf("pending consumer resurrected deleted evidence: exchanges=%d persisted_signals=%d visible_signals=%d", exchanges, signals, len(tr.PassiveSignals(nil, 10)))
	}
}
