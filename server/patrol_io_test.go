package server

import (
	"sync/atomic"
	"testing"
	"time"
)

func TestPatrolSnapshotUsesMemoryOnly(t *testing.T) {
	g := newWorkerFailureGuardWithBudget(nil, 10)
	var reads atomic.Int32
	g.setMaxProbeToolsResolver(func() (int, string) {
		reads.Add(1)
		return 4, "task"
	})
	if snapshot := g.HealthSnapshot(); snapshot.ToolBudget != 10 || reads.Load() != 0 {
		t.Fatalf("snapshot performed budget I/O: budget=%d resolver_calls=%d", snapshot.ToolBudget, reads.Load())
	}
	if blocked, reason, _ := g.reserveBefore("Bash", []byte(`{"command":"fixture"}`)); blocked {
		t.Fatal(reason)
	}
	if snapshot := g.HealthSnapshot(); snapshot.ToolBudget != 4 || snapshot.ToolCalls != 1 || reads.Load() != 1 {
		t.Fatalf("snapshot did not use latest admitted budget: %+v resolver_calls=%d", snapshot, reads.Load())
	}
	t.Log("patrol uses memory; tool admission refreshes the cached limit")
}

func TestProbeBudgetReadDoesNotHoldWorkerStateMutex(t *testing.T) {
	for _, reserve := range []bool{false, true} {
		t.Run(map[bool]string{false: "before", true: "reserve"}[reserve], func(t *testing.T) {
			g := newWorkerFailureGuardWithBudget(nil, 10)
			entered, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
			g.setMaxProbeToolsResolver(func() (int, string) {
				close(entered)
				<-release
				return 10, "task"
			})
			go func() {
				if reserve {
					g.reserveBefore("Bash", nil)
				} else {
					g.before("Bash", nil)
				}
				close(done)
			}()
			select {
			case <-entered:
			case <-time.After(3 * time.Second):
				close(release)
				t.Fatal("budget resolver was not reached")
			}
			available := g.mu.TryLock()
			if available {
				g.mu.Unlock()
			}
			close(release)
			select {
			case <-done:
			case <-time.After(3 * time.Second):
				t.Fatal("tool admission did not finish")
			}
			t.Logf("budget_read_blocked=true worker_state_mutex_available=%v", available)
			if !available {
				t.Fatal("worker state mutex held across budget I/O")
			}
		})
	}
}
