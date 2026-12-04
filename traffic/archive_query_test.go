package traffic

import (
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
	"time"
)

func insertArchiveQueryFixture(t *testing.T, store *Traffic, id, path string, body bool) {
	t.Helper()
	if _, err := store.DB().Exec(`INSERT INTO exchanges(id,ts,host,method,url_template,url,status,content_type,req_len,resp_len,path)
VALUES(?,1,'test.invalid','POST','/','https://test.invalid/',200,'application/octet-stream',3,3,?)`, id, path); err != nil {
		t.Fatal(err)
	}
	if body {
		if _, err := store.DB().Exec(`INSERT INTO exchange_bodies(id,req_head,req_body,resp_head,resp_body) VALUES(?,'request',?,'response',?)`, id, []byte{0, 0xff, 1}, []byte{1, 0xfe, 0}); err != nil {
			t.Fatal(err)
		}
	}
}

func readArchiveQueryFixture(t *testing.T, dir string, streamed bool) []ArchiveExchange {
	t.Helper()
	if !streamed {
		data, err := os.ReadFile(filepath.Join(dir, "traffic.json"))
		if err != nil {
			t.Fatal(err)
		}
		var snapshot ArchiveSnapshot
		if err := json.Unmarshal(data, &snapshot); err != nil {
			t.Fatal(err)
		}
		return snapshot.Exchanges
	}
	file, err := os.Open(filepath.Join(dir, ArchiveStreamName))
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	var items []ArchiveExchange
	decoder := json.NewDecoder(file)
	for {
		var item ArchiveExchange
		if err := decoder.Decode(&item); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			t.Fatal(err)
		}
		items = append(items, item)
	}
	return items
}

func TestTrafficArchiveSingleConnection(t *testing.T) {
	for _, streamed := range []bool{false, true} {
		name := "legacy"
		if streamed {
			name = "ndjson"
		}
		t.Run(name, func(t *testing.T) {
			store, err := OpenStore(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			defer store.Close()
			store.DB().SetMaxOpenConns(1)
			insertArchiveQueryFixture(t, store, "test-b", "", true)
			insertArchiveQueryFixture(t, store, "test-a", "", true)
			dir := t.TempDir()
			result := make(chan error, 1)
			go func() {
				count, ids, err := store.ExportArchiveHosts([]string{"test.invalid"}, dir, streamed)
				if err == nil && (count != 2 || !reflect.DeepEqual(ids["test.invalid"], []string{"test-a", "test-b"})) {
					err = errors.New("archive query changed count or ordering")
				}
				result <- err
			}()
			select {
			case err := <-result:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(2 * time.Second):
				// Closing the pool also wakes a blocked second-connection request,
				// so the baseline regression does not leak its export goroutine.
				store.DB().Close()
				<-result
				t.Fatal("archive export waited for a second SQLite connection")
			}
			items := readArchiveQueryFixture(t, dir, streamed)
			if len(items) != 2 || items[0].ID != "test-a" || items[1].ID != "test-b" ||
				!reflect.DeepEqual(items[0].ReqBody, []byte{0, 0xff, 1}) || !reflect.DeepEqual(items[1].RespBody, []byte{1, 0xfe, 0}) {
				t.Fatalf("archive body or ordering changed: %+v", items)
			}
			if stats := store.DB().Stats(); stats.InUse != 0 || stats.OpenConnections != 1 {
				t.Fatalf("archive connection was not returned: %+v", stats)
			}
		})
	}
}

func TestTrafficArchiveQueryInMemory(t *testing.T) {
	database, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	database.SetMaxOpenConns(1)
	store := &Traffic{dir: t.TempDir(), db: database}
	if err := store.initIndex(); err != nil {
		t.Fatal(err)
	}
	insertArchiveQueryFixture(t, store, "test-memory", "", true)
	if count, err := store.ExportHosts([]string{"test.invalid"}, t.TempDir()); err != nil || count != 1 {
		t.Fatalf("in-memory archive count=%d err=%v", count, err)
	}
}

func TestTrafficArchiveQueryMissingAndLegacyBodies(t *testing.T) {
	for _, mode := range []string{"missing", "legacy", "legacy-missing-files", "legacy-read-error"} {
		t.Run(mode, func(t *testing.T) {
			store, err := OpenStore(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			defer store.Close()
			store.DB().SetMaxOpenConns(1)
			path := ""
			if mode != "missing" {
				path = "test-legacy"
			}
			insertArchiveQueryFixture(t, store, "test-body-fallback", path, false)
			if mode == "legacy" {
				if err := os.MkdirAll(filepath.Join(store.dir, path), 0o700); err != nil {
					t.Fatal(err)
				}
				for _, side := range []string{"request", "response"} {
					if err := os.WriteFile(filepath.Join(store.dir, path, side+".http"), []byte("test-"+side), 0o600); err != nil {
						t.Fatal(err)
					}
				}
			}
			if mode == "legacy-read-error" {
				if err := os.MkdirAll(filepath.Join(store.dir, path, "request.http"), 0o700); err != nil {
					t.Fatal(err)
				}
			}
			dir := t.TempDir()
			count, err := store.ExportHosts([]string{"test.invalid"}, dir)
			if mode == "missing" {
				if !errors.Is(err, sql.ErrNoRows) || count != 0 {
					t.Fatalf("missing body count=%d err=%v", count, err)
				}
				return
			}
			if mode == "legacy-read-error" {
				if err == nil || count != 0 {
					t.Fatalf("legacy read failure count=%d err=%v", count, err)
				}
				return
			}
			if err != nil || count != 1 {
				t.Fatalf("legacy archive count=%d err=%v", count, err)
			}
			items := readArchiveQueryFixture(t, dir, false)
			if len(items) != 1 || (mode == "legacy" && (items[0].ReqHead != "test-request" || items[0].RespHead != "test-response")) {
				t.Fatalf("legacy body fallback changed: %+v", items)
			}
		})
	}
}

func TestTrafficArchiveQueryConcurrentExports(t *testing.T) {
	store, err := OpenStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	store.DB().SetMaxOpenConns(1)
	insertArchiveQueryFixture(t, store, "test-concurrent-export", "", true)
	var group sync.WaitGroup
	for index := range 4 {
		dir := t.TempDir()
		group.Go(func() {
			if count, _, err := store.ExportArchiveHosts([]string{"test.invalid"}, dir, index%2 == 0); err != nil || count != 1 {
				t.Errorf("concurrent export count=%d err=%v", count, err)
			}
		})
	}
	group.Wait()
	if stats := store.DB().Stats(); stats.InUse != 0 {
		t.Fatalf("concurrent exports retained connections: %+v", stats)
	}
}
