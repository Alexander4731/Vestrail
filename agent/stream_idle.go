package agent

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"
)

var ErrStreamIdleTimeout = errors.New("llm: SSE stream idle timeout")

// Read stays on the caller's goroutine. Cancellation interrupts net/http's Body;
// no reader can retain the caller's buffer after Read returns.
type idleWatchdogBody struct {
	io.ReadCloser
	parent           context.Context
	cancel           context.CancelCauseFunc
	timeout          time.Duration
	mu               sync.Mutex
	timer            *time.Timer
	deadline         time.Time
	stopped, expired bool
	closeOnce        sync.Once
	closeErr         error
}

func newIdleWatchdogBody(body io.ReadCloser, parent context.Context, cancel context.CancelCauseFunc, timeout time.Duration) *idleWatchdogBody {
	w := &idleWatchdogBody{ReadCloser: body, parent: parent, cancel: cancel, timeout: timeout, deadline: time.Now().Add(timeout)}
	if timeout > 0 {
		w.mu.Lock()
		w.timer = time.AfterFunc(timeout, w.check)
		w.mu.Unlock()
	}
	return w
}

func (w *idleWatchdogBody) check() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.stopped {
		return
	}
	if remaining := time.Until(w.deadline); remaining > 0 {
		w.timer.Reset(remaining)
		return
	}
	w.stopped = true
	if w.parent.Err() == nil {
		w.expired = true
		w.cancel(ErrStreamIdleTimeout)
	}
}

func (w *idleWatchdogBody) Read(p []byte) (int, error) {
	n, err := w.ReadCloser.Read(p)
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.parent.Err() != nil {
		return n, w.parent.Err()
	}
	if w.expired {
		return n, fmt.Errorf("%w (%s without chunk)", ErrStreamIdleTimeout, w.timeout)
	}
	if err != nil {
		w.stopped = true
		if w.timer != nil {
			w.timer.Stop()
		}
	} else if n > 0 {
		w.deadline = time.Now().Add(w.timeout)
	}
	return n, err
}

func (w *idleWatchdogBody) Close() error {
	w.closeOnce.Do(func() {
		w.mu.Lock()
		w.stopped = true
		if w.timer != nil {
			w.timer.Stop()
		}
		w.mu.Unlock()
		w.cancel(nil)
		w.closeErr = w.ReadCloser.Close()
	})
	return w.closeErr
}
