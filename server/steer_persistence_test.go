package server

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestWorkerFailedSteerPersistenceStillClosesMailbox(t *testing.T) {
	e := NewEngine(nil)
	_, cancel := context.WithCancelCause(t.Context())
	defer cancel(nil)
	e.registerWork(1, cancel)
	input, err := e.admitWorkSteer(1, "unsaved message")
	if err != nil {
		t.Fatal(err)
	}
	input.err = errors.New("fixture persistence failure")
	close(input.ready)
	message, ok := e.drainWorkSteer(1, true)
	if ok || message != "" {
		t.Fatal("unpersisted message was delivered")
	}
	late := e.SteerWork(1, "message after Stop returned")
	t.Logf("unsaved_message_delivered=%v late_steer_error=%v", ok, late)
	if late == nil {
		t.Fatal("Stop accepted a late message after returning without a continuation")
	}
}

func TestWorkerFailedSteerPersistenceKeepsConcurrentSavedMessage(t *testing.T) {
	e := NewEngine(nil)
	_, cancel := context.WithCancelCause(t.Context())
	defer cancel(nil)
	e.registerWork(1, cancel)
	failed, err := e.admitWorkSteer(1, "unsaved message")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan string, 1)
	go func() { message, _ := e.drainWorkSteer(1, true); done <- message }()
	deadline := time.Now().Add(3 * time.Second)
	for {
		e.workMu.Lock()
		detached := len(e.work[1].steering) == 0
		e.workMu.Unlock()
		if detached {
			break
		}
		if time.Now().After(deadline) {
			close(failed.ready)
			t.Fatal("mailbox was not detached")
		}
		time.Sleep(time.Millisecond)
	}
	if err := e.SteerWork(1, "saved message"); err != nil {
		close(failed.ready)
		t.Fatal(err)
	}
	failed.err = errors.New("fixture persistence failure")
	close(failed.ready)
	select {
	case message := <-done:
		if message != "saved message" {
			t.Fatalf("concurrent persisted steer lost: %q", message)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("closing drain did not finish")
	}
	if _, ok := e.drainWorkSteer(1, true); ok {
		t.Fatal("saved message delivered more than once")
	}
	if err := e.SteerWork(1, "late"); err == nil {
		t.Fatal("mailbox did not close after delivery")
	}
}
