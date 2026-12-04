package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"
	"time"
)

type failingRPCWriter struct{ err error }

func (w failingRPCWriter) Write([]byte) (int, error) { return 0, w.err }

func TestConnCanceledCallsDoNotRetainPendingResponses(t *testing.T) {
	reader, writer := io.Pipe()
	t.Cleanup(func() { reader.Close(); writer.Close() })
	c := newConn(reader, &bytes.Buffer{})
	for range 32 {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if _, err := c.call(ctx, "tools/call", nil); !errors.Is(err, context.Canceled) {
			t.Fatalf("call error = %v", err)
		}
	}
	c.mu.Lock()
	pending := len(c.pending)
	c.mu.Unlock()
	if pending != 0 {
		t.Fatalf("canceled requests retained %d pending response channels", pending)
	}
}

func TestConnFailedWriteDoesNotRetainPendingResponse(t *testing.T) {
	reader, writer := io.Pipe()
	t.Cleanup(func() { reader.Close(); writer.Close() })
	writeErr := errors.New("test transport write failed")
	c := newConn(reader, failingRPCWriter{writeErr})
	if _, err := c.call(t.Context(), "tools/list", nil); !errors.Is(err, writeErr) {
		t.Fatalf("call error = %v", err)
	}
	c.mu.Lock()
	pending := len(c.pending)
	c.mu.Unlock()
	if pending != 0 {
		t.Fatalf("failed write retained %d pending response channels", pending)
	}
}

func TestConnOversizedFrameReportsTransportCause(t *testing.T) {
	// A local response only; no external processes or targets.
	c := newConn(strings.NewReader(strings.Repeat("x", 8*1024*1024+1)+"\n"), &bytes.Buffer{})
	_, err := c.call(t.Context(), "tools/list", nil)
	if err == nil || !strings.Contains(err.Error(), "token too long") {
		t.Fatalf("oversized frame lost its scanner cause: %v", err)
	}
}

func TestConnBlockedWriteHonorsCancellation(t *testing.T) {
	reader, serverOutput := io.Pipe()
	serverInput, writer := io.Pipe()
	t.Cleanup(func() { reader.Close(); serverOutput.Close(); serverInput.Close(); writer.Close() })
	c := newConn(reader, writer)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { _, err := c.call(ctx, "tools/list", nil); done <- err }()
	// No server reads the request; the transport write is necessarily blocked.
	time.Sleep(20 * time.Millisecond)
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("write cancellation error = %v", err)
		}
	case <-time.After(150 * time.Millisecond):
		writer.Close()
		<-done
		t.Fatal("request cancellation remained blocked in transport Write")
	}
}

type observedPipeWriter struct {
	*io.PipeWriter
	started chan struct{}
	once    sync.Once
}

func (w *observedPipeWriter) Write(data []byte) (int, error) {
	w.once.Do(func() { close(w.started) })
	return w.PipeWriter.Write(data)
}

func TestConnQueuedCancellationDoesNotCloseAnotherCall(t *testing.T) {
	reader, serverOutput := io.Pipe()
	serverInput, pipeWriter := io.Pipe()
	t.Cleanup(func() { reader.Close(); serverOutput.Close(); serverInput.Close(); pipeWriter.Close() })
	writer := &observedPipeWriter{PipeWriter: pipeWriter, started: make(chan struct{})}
	c := newConn(reader, writer)
	firstCtx, firstCancel := context.WithCancel(t.Context())
	defer firstCancel()
	firstDone := make(chan error, 1)
	go func() { _, err := c.call(firstCtx, "tools/list", nil); firstDone <- err }()
	<-writer.started
	queuedCtx, cancel := context.WithCancel(t.Context())
	queuedDone := make(chan error, 1)
	go func() { _, err := c.call(queuedCtx, "tools/list", nil); queuedDone <- err }()
	cancel()
	select {
	case err := <-queuedDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("queued cancellation = %v", err)
		}
	case <-time.After(150 * time.Millisecond):
		t.Fatal("queued request ignored cancellation")
	}
	select {
	case err := <-firstDone:
		t.Fatalf("canceling a queued request interrupted the current writer: %v", err)
	default:
	}
	firstCancel()
	if err := <-firstDone; !errors.Is(err, context.Canceled) {
		t.Fatalf("first request cancellation = %v", err)
	}
	<-c.closeCh
	if _, err := c.call(t.Context(), "tools/list", nil); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("partially written transport remained reusable: %v", err)
	}
}

type shortRPCWriter struct{}

func (shortRPCWriter) Write(data []byte) (int, error) { return len(data) - 1, nil }

func TestConnShortWriteIsAnError(t *testing.T) {
	reader, writer := io.Pipe()
	t.Cleanup(func() { reader.Close(); writer.Close() })
	c := newConn(reader, shortRPCWriter{})
	if _, err := c.call(t.Context(), "tools/list", nil); !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("short transport write was not rejected: %v", err)
	}
	c.mu.Lock()
	pending := len(c.pending)
	c.mu.Unlock()
	if pending != 0 {
		t.Fatalf("short write retained %d pending responses", pending)
	}
}

func TestConnMatchingFinalResponseWinsOverEOF(t *testing.T) {
	for range 24 {
		reader, serverOutput := io.Pipe()
		serverInput, writer := io.Pipe()
		c := newConn(reader, writer)
		go func() {
			defer serverInput.Close()
			defer serverOutput.Close()
			var request rpcRequest
			if json.NewDecoder(serverInput).Decode(&request) == nil {
				json.NewEncoder(serverOutput).Encode(rpcResponse{JSONRPC: "2.0", ID: request.ID, Result: json.RawMessage(`{"test":"complete"}`)})
			}
		}()
		result, err := c.call(t.Context(), "tools/list", nil)
		writer.Close()
		reader.Close()
		if err != nil || string(result) != `{"test":"complete"}` {
			t.Fatalf("lost matching final response: %s %v", result, err)
		}
	}
}

type responseBeforeCancelWriter struct {
	connection **conn
	cancel     context.CancelFunc
}

func (w responseBeforeCancelWriter) Write(data []byte) (int, error) {
	var request rpcRequest
	if err := json.Unmarshal(data, &request); err != nil {
		return 0, err
	}
	c := *w.connection
	c.mu.Lock()
	response := c.pending[request.ID]
	c.mu.Unlock()
	response <- rpcResponse{JSONRPC: "2.0", ID: request.ID, Result: json.RawMessage(`{"test":"already-completed"}`)}
	w.cancel()
	return len(data), nil
}

func TestConnKnownResultWinsOverLaterCancellation(t *testing.T) {
	reader, writer := io.Pipe()
	t.Cleanup(func() { reader.Close(); writer.Close() })
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var connection *conn
	connection = newConn(reader, responseBeforeCancelWriter{connection: &connection, cancel: cancel})
	result, err := connection.call(ctx, "tools/list", nil)
	if err != nil || string(result) != `{"test":"already-completed"}` {
		t.Fatalf("already completed response was lost to later cancellation: %s %v", result, err)
	}
}
