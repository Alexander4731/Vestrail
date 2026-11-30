package rootio

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestScopedRegularFilesAndReadLimit(t *testing.T) {
	dir := t.TempDir()
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	path := filepath.Join("docs", "note.txt")
	if err := WriteFile(root, path, []byte("note"), 0o600); err != nil {
		t.Fatal(err)
	}
	if data, err := ReadFile(root, path, 4); err != nil || string(data) != "note" {
		t.Fatalf("read returned %q, %v", data, err)
	}
	if _, err := ReadFile(root, path, 3); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("oversize read returned %v", err)
	}
	if _, err := ReadFile(root, filepath.Join("..", "note.txt"), 4); !errors.Is(err, ErrUnsafePath) {
		t.Fatalf("traversal returned %v", err)
	}
	outside := t.TempDir()
	link := filepath.Join(dir, "alias")
	if err := os.Symlink(outside, link); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	if err := WriteFile(root, filepath.Join("alias", "note.txt"), []byte("note"), 0o600); !errors.Is(err, ErrUnsafePath) {
		t.Fatalf("write through symlink returned %v", err)
	}
}
