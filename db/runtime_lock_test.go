package db

import (
	"context"
	"errors"
	"io"
	"net"
	"net/url"
	"sync/atomic"
	"testing"
	"time"
)

func TestRuntimeLockReportsConnectionLoss(t *testing.T) {
	d := reliabilityDB(t)
	lost := make(chan error, 1)
	lock, err := d.AcquireRuntimeLock(t.Context(), func(err error) { lost <- err })
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Close()
	pid := lock.conn.PgConn().PID()
	var terminated bool
	if err := d.QueryRow(`SELECT pg_terminate_backend($1)`, pid).Scan(&terminated); err != nil || !terminated {
		t.Fatalf("terminate fixture session: %v %v", terminated, err)
	}
	select {
	case err := <-lost:
		if !errors.Is(err, ErrRuntimeLockLost) {
			t.Fatalf("lost cause=%v", err)
		}
	case <-time.After(runtimeLockInterval + 5*time.Second):
		t.Fatal("lost runtime session did not cancel execution")
	}
	select {
	case err := <-lost:
		t.Fatalf("duplicate lost callback: %v", err)
	default:
	}
	lock.Close()
	replacement, err := d.AcquireRuntimeLock(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	replacement.Close()
}

func TestRuntimeLockCancellationDoesNotReportLoss(t *testing.T) {
	d := reliabilityDB(t)
	ctx, cancel := context.WithCancel(t.Context())
	lost := make(chan error, 1)
	lock, err := d.AcquireRuntimeLock(ctx, func(err error) { lost <- err })
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	cancel()
	lock.Close()
	lock.Close()
	select {
	case err := <-lost:
		t.Fatalf("intentional cancellation reported as lock loss: %v", err)
	default:
	}
}

type slowRuntimeReply struct {
	ctx         context.Context
	destination io.Writer
	armed       atomic.Bool
	released    chan struct{}
}

func (s *slowRuntimeReply) Write(p []byte) (int, error) {
	if s.armed.CompareAndSwap(true, false) {
		select {
		case <-time.After(3 * time.Second):
		case <-s.ctx.Done():
			return 0, s.ctx.Err()
		}
		close(s.released)
	}
	return s.destination.Write(p)
}

func TestRuntimeLockToleratesSlowReply(t *testing.T) {
	d := reliabilityDB(t)
	dsn, err := url.Parse(d.dsn)
	if err != nil || dsn.Scheme == "" {
		t.Skip("slow-reply fixture requires a PostgreSQL URL")
	}
	upstream := dsn.Host
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	reply := &slowRuntimeReply{ctx: ctx, released: make(chan struct{})}
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		client, err := listener.Accept()
		if err != nil {
			return
		}
		defer client.Close()
		server, err := net.Dial("tcp", upstream)
		if err != nil {
			return
		}
		defer server.Close()
		stop := context.AfterFunc(ctx, func() { client.Close(); server.Close() })
		defer stop()
		reply.destination = client
		copied := make(chan struct{})
		go func() { io.Copy(server, client); close(copied) }()
		io.Copy(reply, server)
		client.Close()
		server.Close()
		<-copied
	}()
	t.Cleanup(func() { cancel(); listener.Close(); <-finished })
	dsn.Host = listener.Addr().String()
	d.dsn = dsn.String()
	lost := make(chan error, 1)
	lock, err := d.AcquireRuntimeLock(ctx, func(err error) { lost <- err })
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Close()
	reply.armed.Store(true)
	select {
	case <-reply.released:
	case err := <-lost:
		t.Fatalf("three-second reply killed the runtime: %v", err)
	case <-time.After(runtimeLockInterval + 8*time.Second):
		t.Fatal("runtime heartbeat did not traverse the slow-reply fixture")
	}
	select {
	case err := <-lost:
		t.Fatalf("slow but healthy connection was classified as lost: %v", err)
	case <-time.After(runtimeLockInterval + time.Second):
	}
}
