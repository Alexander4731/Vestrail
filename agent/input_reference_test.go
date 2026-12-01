package agent

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/Alexander4731/Vestrail/kernel"
)

func TestDirectoryIsInputContextOnly(t *testing.T) {
	dir := t.TempDir()
	ref := kernel.ArtifactRef{Path: dir, PathType: "directory", Provenance: "source_code", Valid: true}
	got, batches, err := VerifyInputReference(context.Background(), "", ref)
	if err != nil || got.Digest != "" || len(batches) != 0 {
		t.Fatalf("directory input: %+v %v", got, err)
	}
	if _, _, err := VerifyArtifact(context.Background(), "", ref); err == nil {
		t.Fatal("directory accepted as output evidence")
	}
	ref.PathType = ""
	if _, _, err := VerifyInputReference(context.Background(), "", ref); err == nil {
		t.Fatal("legacy file semantics changed")
	}
	ref.Path = filepath.Join(dir, "source.go")
	os.WriteFile(ref.Path, []byte("package sample"), 0600)
	if _, _, err := VerifyInputReference(context.Background(), dir, ref); err != nil {
		t.Fatal(err)
	}
	ref.PathType = "directory"
	if _, _, err := VerifyInputReference(context.Background(), "", ref); err == nil {
		t.Fatal("file accepted as directory")
	}
}

func TestVerifyArtifactRequiresExplicitRoot(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "fixture.txt")
	if err := os.WriteFile(path, []byte("fixture"), 0600); err != nil {
		t.Fatal(err)
	}
	ref := kernel.ArtifactRef{Path: path, Provenance: "source_code"}
	if _, _, err := VerifyArtifact(t.Context(), "", ref); err == nil {
		t.Fatal("accepted an absolute file without a configured working root")
	}
	verified, _, err := VerifyArtifact(t.Context(), dir, ref)
	if err != nil || !verified.Valid {
		t.Fatalf("rejected file inside configured root: %v", err)
	}
	if _, _, err := VerifyArtifact(t.Context(), t.TempDir(), ref); err == nil {
		t.Fatal("accepted a file outside the configured working root")
	}
}
