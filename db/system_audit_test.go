package db

import "testing"

func TestSystemAuditWindow(t *testing.T) {
	d, err := Open(testDSN(t))
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	newTask := func() *ExplorationStore {
		t.Helper()
		id, err := d.CreateExploration("test", "audit fixture")
		if err != nil {
			t.Fatal(err)
		}
		return d.Exploration(id)
	}
	task, other := newTask(), newTask()
	defer d.Exec("DELETE FROM explorations WHERE id IN ($1,$2)", task.expID, other.expID)
	add := func(es *ExplorationStore, worker, kind string, n int) {
		t.Helper()
		_, err := d.Exec("INSERT INTO activity(exploration_id, worker, kind) SELECT $1,$2,$3 FROM generate_series(1,$4::int)", es.expID, worker, kind, n)
		if err != nil {
			t.Fatal(err)
		}
	}
	page := func(before int64, want int, more bool) []Activity {
		t.Helper()
		rows, hasMore, err := task.ActivityPage(ActivitySessionFilter{System: true}, before, 200)
		if err != nil || len(rows) != want || hasMore != more {
			t.Fatalf("before=%d: count=%d more=%v err=%v", before, len(rows), hasMore, err)
		}
		for i, a := range rows {
			if (a.Worker != "system" && a.Kind != "llm_switch" && a.Kind != "llm_failover") || (i > 0 && a.ID <= rows[i-1].ID) {
				t.Fatalf("unexpected order/classification at id=%d", a.ID)
			}
		}
		return rows
	}
	add(other, "system", "text", 1)
	add(task, "planner", "text", 49999)
	page(0, 0, false)
	add(task, "system", "text", 1)
	single := page(0, 1, false)
	add(task, "planner", "llm_switch", 150)
	add(task, "mainagent", "llm_failover", 150)
	recent := page(0, 200, true)
	older := page(recent[0].ID, 101, false)
	if older[0].ID != single[0].ID || older[len(older)-1].ID >= recent[0].ID {
		t.Fatal("incomplete or overlapping history")
	}
}
