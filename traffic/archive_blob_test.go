package traffic

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writeArchiveBlobFixture(t testing.TB, dir string, size int64) (string, string) {
	t.Helper()
	file, err := os.CreateTemp(dir, "blob-fixture-")
	if err != nil {
		t.Fatal(err)
	}
	hash := sha256.New()
	chunk := []byte(strings.Repeat("archive-blob-test", 4096))
	writer := io.MultiWriter(file, hash)
	for remaining := size; remaining > 0; {
		length := min(int64(len(chunk)), remaining)
		if _, err := writer.Write(chunk[:length]); err != nil {
			file.Close()
			t.Fatal(err)
		}
		remaining -= length
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	return hex.EncodeToString(hash.Sum(nil)), file.Name()
}

func writeBlobArchiveFixture(t testing.TB, root, hash, source string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Join(root, "blobs"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(source, filepath.Join(root, "blobs", hash+".bin")); err != nil {
		t.Fatal(err)
	}
	manifest, err := json.Marshal(ArchiveSnapshot{Version: 1, Blobs: []string{hash}})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "traffic.json"), manifest, 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestTrafficArchiveBlobRoundTrip(t *testing.T) {
	store, err := OpenStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	root := t.TempDir()
	hash, source := writeArchiveBlobFixture(t, root, 4<<20)
	writeBlobArchiveFixture(t, root, hash, source)
	if _, err := store.ImportArchive(root); err != nil {
		t.Fatal(err)
	}
	const host = "test.invalid"
	if _, err := store.DB().Exec(`INSERT INTO exchanges(id,ts,host,method,url_template,url,status,content_type,req_len,resp_len,path)
VALUES('test-archive-blob',1,?,'GET','/','https://test.invalid/',200,'application/octet-stream',0,4194304,'')`, host); err != nil {
		t.Fatal(err)
	}
	if _, err := store.DB().Exec(`INSERT INTO exchange_bodies(id,req_head,resp_head,resp_blob) VALUES('test-archive-blob','','',?)`, hash); err != nil {
		t.Fatal(err)
	}
	exported := t.TempDir()
	if count, err := store.ExportHosts([]string{host}, exported); err != nil || count != 1 {
		t.Fatalf("export count=%d err=%v", count, err)
	}
	// Legacy exports permit reusing the output directory. Blob streaming must
	// not narrow that existing contract to exclusive output files.
	if count, err := store.ExportHosts([]string{host}, exported); err != nil || count != 1 {
		t.Fatalf("repeat export count=%d err=%v", count, err)
	}
	file, err := os.Open(filepath.Join(exported, "blobs", hash+".bin"))
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	digest := sha256.New()
	length, err := io.Copy(digest, file)
	if err != nil || length != 4<<20 || hex.EncodeToString(digest.Sum(nil)) != hash {
		t.Fatalf("exported blob length=%d err=%v digest=%x", length, err, digest.Sum(nil))
	}
}

func TestTrafficArchiveBlobRejectsCorruptSource(t *testing.T) {
	for _, existing := range []bool{false, true} {
		t.Run(fmt.Sprintf("existing=%t", existing), func(t *testing.T) {
			store, err := OpenStore(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			defer store.Close()
			root := t.TempDir()
			hash, source := writeArchiveBlobFixture(t, root, 1<<20)
			writeBlobArchiveFixture(t, root, hash, source)
			if existing {
				if _, err := store.ImportArchive(root); err != nil {
					t.Fatal(err)
				}
			}
			if err := os.WriteFile(filepath.Join(root, "blobs", hash+".bin"), []byte("corrupt"), 0o600); err != nil {
				t.Fatal(err)
			}
			if _, err := store.ImportArchive(root); err == nil || !strings.Contains(err.Error(), "checksum mismatch") {
				t.Fatalf("corrupt source accepted: %v", err)
			}
			destination := filepath.Join(store.dir, "_blobs", "sha256", hash[:2], hash+".bin")
			info, err := os.Stat(destination)
			if existing && (err != nil || info.Size() != 1<<20) {
				t.Fatalf("existing blob changed: info=%v err=%v", info, err)
			}
			if !existing && !os.IsNotExist(err) {
				t.Fatalf("corrupt blob published: %v", err)
			}
			temporary, err := filepath.Glob(filepath.Join(filepath.Dir(destination), ".archive-blob-*"))
			if err != nil || len(temporary) != 0 {
				t.Fatalf("temporary blobs remain: %v %v", temporary, err)
			}
		})
	}
}

func TestTrafficArchiveBlobCopyFailureCleanup(t *testing.T) {
	root := t.TempDir()
	_, source := writeArchiveBlobFixture(t, root, 1<<20)
	destination := filepath.Join(root, "existing-directory")
	if err := os.Mkdir(destination, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := copyArchiveBlob(source, destination, "", 0o600); err == nil {
		t.Fatal("publishing over a directory succeeded")
	}
	if info, err := os.Stat(destination); err != nil || !info.IsDir() {
		t.Fatalf("existing destination changed: %v %v", info, err)
	}
	temporary, err := filepath.Glob(filepath.Join(root, ".archive-blob-*"))
	if err != nil || len(temporary) != 0 {
		t.Fatalf("temporary blobs remain after publication failure: %v %v", temporary, err)
	}
}

func BenchmarkTrafficArchiveBlob(b *testing.B) {
	for _, size := range []int64{1 << 20, 32 << 20} {
		b.Run(fmt.Sprintf("%dMiB", size>>20), func(b *testing.B) {
			root := b.TempDir()
			hash, source := writeArchiveBlobFixture(b, root, size)
			writeBlobArchiveFixture(b, root, hash, source)
			store, err := OpenStore(b.TempDir())
			if err != nil {
				b.Fatal(err)
			}
			defer store.Close()
			if _, err := store.ImportArchive(root); err != nil {
				b.Fatal(err)
			}
			if _, err := store.DB().Exec(`INSERT INTO exchanges(id,ts,host,method,url_template,url,status,content_type,req_len,resp_len,path)
VALUES('test-archive-blob',1,'test.invalid','GET','/','https://test.invalid/',200,'application/octet-stream',0,?,'')`, size); err != nil {
				b.Fatal(err)
			}
			if _, err := store.DB().Exec(`INSERT INTO exchange_bodies(id,req_head,resp_head,resp_blob) VALUES('test-archive-blob','','',?)`, hash); err != nil {
				b.Fatal(err)
			}
			b.Run("export", func(b *testing.B) {
				parent := b.TempDir()
				b.SetBytes(size)
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					if _, err := store.ExportHosts([]string{"test.invalid"}, filepath.Join(parent, fmt.Sprint(i))); err != nil {
						b.Fatal(err)
					}
				}
			})
			b.Run("import", func(b *testing.B) {
				fresh, err := OpenStore(b.TempDir())
				if err != nil {
					b.Fatal(err)
				}
				defer fresh.Close()
				destination := filepath.Join(fresh.dir, "_blobs", "sha256", hash[:2], hash+".bin")
				b.SetBytes(size)
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					b.StopTimer()
					if err := os.Remove(destination); err != nil && !os.IsNotExist(err) {
						b.Fatal(err)
					}
					b.StartTimer()
					if _, err := fresh.ImportArchive(root); err != nil {
						b.Fatal(err)
					}
				}
			})
			b.Run("import-existing", func(b *testing.B) {
				b.SetBytes(size)
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					if _, err := store.ImportArchive(root); err != nil {
						b.Fatal(err)
					}
				}
			})
		})
	}
}
