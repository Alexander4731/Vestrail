package server

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/Alexander4731/Vestrail/db"
	"github.com/Alexander4731/Vestrail/enrich"
	"github.com/Alexander4731/Vestrail/traffic"
)

func openEnrichmentShutdownDB(t *testing.T) *db.DB {
	t.Helper()
	dsn, _, err := db.DSN()
	if err != nil {
		t.Skipf("no integration database: %v", err)
	}
	pg, err := db.Open(dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { pg.Close() })
	return pg
}

func TestManagerEnrichmentShutdownProxyCallbackLock(t *testing.T) {
	pg := openEnrichmentShutdownDB(t)
	manager := &Manager{pg: pg, assets: pg.Assets()}
	enteredProxy := make(chan struct{})
	releaseProxy := make(chan struct{})
	var once sync.Once
	manager.enrich = enrich.New(manager.assets, func() string {
		once.Do(func() { close(enteredProxy) })
		<-releaseProxy
		// Real ProxyAddr does the same locking. A Close holding manager.mu
		// while waiting for this callback would deadlock.
		return manager.ProxyAddr()
	}, 1)
	t.Cleanup(func() { manager.Close() })
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	manager.enrich.ProbeSite(1, server.URL)
	select {
	case <-enteredProxy:
	case <-time.After(time.Second):
		t.Fatal("proxy callback fixture did not start")
	}
	closed := make(chan error, 1)
	go func() { closed <- manager.Close() }()
	// Wait until Close has initiated cancellation, without holding manager.mu.
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := manager.enrich.CloseContext(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("blocked proxy callback close error=%v", err)
	}
	close(releaseProxy)
	select {
	case err := <-closed:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("manager shutdown deadlocked with its proxy callback")
	}
}

func TestManagerEnrichmentShutdownTimeoutRetainsStores(t *testing.T) {
	pg := openEnrichmentShutdownDB(t)
	pg.DB.SetMaxOpenConns(1)
	connection, err := pg.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()
	store, err := traffic.OpenStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	manager := &Manager{pg: pg, assets: pg.Assets(), traffic: store}
	manager.enrich = enrich.New(manager.assets, nil, 1)
	t.Cleanup(func() { manager.Close() })
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		w.Write([]byte("test shutdown body"))
	}))
	defer server.Close()
	beforeWait := pg.DB.Stats().WaitCount
	manager.enrich.ProbeSite(1, server.URL)
	deadline := time.Now().Add(time.Second)
	for pg.DB.Stats().WaitCount <= beforeWait && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if pg.DB.Stats().WaitCount <= beforeWait {
		t.Fatal("enrichment database operation did not enter the blocked pool")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := manager.closeContext(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("blocked manager close error=%v", err)
	}
	if err := store.DB().Ping(); err != nil {
		t.Fatalf("timed out shutdown closed the traffic dependency: %v", err)
	}
	var value int
	if err := connection.QueryRowContext(t.Context(), "SELECT 1").Scan(&value); err != nil || value != 1 {
		t.Fatalf("timed out shutdown invalidated PostgreSQL: value=%d err=%v", value, err)
	}
	connection.Close()
	retry, retryCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer retryCancel()
	if err := pg.PingContext(retry); err != nil {
		t.Fatalf("timed out shutdown closed PostgreSQL before retry: %v", err)
	}
	if err := manager.closeContext(retry); err != nil {
		t.Fatalf("retry manager close after worker release: %v", err)
	}
	if err := store.DB().Ping(); err == nil {
		t.Fatal("successful shutdown did not close the traffic store")
	}
}

func TestManagerEnrichmentShutdownConcurrent(t *testing.T) {
	pg := openEnrichmentShutdownDB(t)
	manager := &Manager{pg: pg, enrich: enrich.New(pg.Assets(), nil, 4)}
	var group sync.WaitGroup
	for range 4 {
		group.Go(func() {
			if err := manager.Close(); err != nil {
				t.Errorf("concurrent manager close: %v", err)
			}
		})
	}
	group.Wait()
}
