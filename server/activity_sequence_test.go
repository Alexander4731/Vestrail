package server

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/Alexander4731/Vestrail/db"
)

func TestActivitySequencePreservesBroadcastOrder(t *testing.T) {
	_, task, engine, _ := auditOperatorTask(t)
	events, unsubscribe := engine.Broadcaster().Subscribe(task.ID)
	defer unsubscribe()
	const count = 32
	var writers sync.WaitGroup
	for i := 0; i < count; i++ {
		writers.Add(1)
		go func() {
			defer writers.Done()
			if result := engine.emitActivity(task, db.Activity{Worker: "system", Kind: "text", Summary: "fixture concurrent write"}); result.ID == 0 {
				t.Error("activity persistence failed")
			}
		}()
	}
	writers.Wait()
	var last int64
	for i := 0; i < count; i++ {
		select {
		case event := <-events:
			if event.ID <= last {
				t.Fatalf("SSE cursor regressed: %d after %d", event.ID, last)
			}
			last = event.ID
		case <-time.After(time.Second):
			t.Fatal("missing broadcast")
		}
	}
}

func TestActivitySequenceCancellationDoesNotLoseOwnership(t *testing.T) {
	var sequence ioSequence
	finish, err := sequence.enter(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if release, err := sequence.enter(ctx); err == nil {
		release()
		t.Fatal("cancelled write admitted")
	}
	finish()
	ctx, stop := context.WithTimeout(t.Context(), time.Second)
	defer stop()
	finish, err = sequence.enter(ctx)
	if err != nil {
		t.Fatal("cancelled waiter stranded the activity sequence")
	}
	finish()
}
