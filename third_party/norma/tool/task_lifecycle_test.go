package tool

import (
	"context"
	"sync"
	"testing"
	"time"
)

// The observer may retain evidence after publication. It must never share the
// task's mutable exit-code address, even when mutation is properly locked.
func TestManagerExitReceiptIsImmutable(t *testing.T) {
	m := newTestManager(t)
	events := make(chan ExecutionEvent, 1)
	ctx := WithExecutionObserver(context.Background(), func(_ context.Context, event ExecutionEvent) error {
		if event.Kind == "process_exited" {
			events <- event
		}
		return nil
	})
	task, err := m.Spawn(SpawnSpec{Command: "exit 0", ExecutionContext: ctx})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-task.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("process did not finish")
	}
	event := <-events
	m.mu.Lock()
	task.ExitCode = 37
	m.mu.Unlock()
	if event.ExitCode == nil || *event.ExitCode != 0 {
		t.Fatalf("published exit receipt changed with task state: %+v", event.ExitCode)
	}
}

func TestManagerConcurrentSpawnCleanup(t *testing.T) {
	m := newTestManager(t)
	var workers sync.WaitGroup
	start := make(chan struct{})
	for range 12 {
		workers.Go(func() {
			<-start
			task, err := m.Spawn(SpawnSpec{Command: "exit 0"})
			if err == nil {
				m.Background(task.ID)
				m.Kill(task.ID)
				m.Get(task.ID)
			}
		})
	}
	workers.Go(func() { <-start; m.Cleanup() })
	workers.Go(func() { <-start; m.Cleanup() })
	close(start)
	workers.Wait()
	if task, err := m.Spawn(SpawnSpec{Command: "exit 0"}); err == nil || task != nil {
		t.Fatal("closed manager accepted a task")
	}
	for _, info := range m.List() {
		if !info.Status.Terminal() {
			t.Fatalf("task still running after cleanup: %+v", info)
		}
	}
}
