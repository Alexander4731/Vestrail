package server

import (
	"archive/zip"
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Alexander4731/Vestrail/internal/testutil"
	"github.com/Autumn-27/norma/skill"
)

func TestSkillPackageIdentity(t *testing.T) {
	load := func(folder, attachment string, method uint16) skill.Skill {
		t.Helper()
		dir := testutil.TempDir(t)
		rr, _ := uploadZip(t, dir, "review.zip", buildZip(t,
			zipFile{name: folder + "/SKILL.md", body: zhSkillMD, method: method},
			zipFile{name: folder + "/notes.txt", body: attachment, method: method}))
		if rr.Code != 201 {
			t.Fatalf("upload: %d %s", rr.Code, rr.Body)
		}
		reg, err := skill.LoadDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		s, ok := reg.Get("中文技能")
		if !ok {
			t.Fatal("missing fixture")
		}
		before, err := json.Marshal(s)
		if err != nil {
			t.Fatal(err)
		}
		s = snapshotSkillPackage(s)
		after, err := json.Marshal(s)
		if err != nil || !bytes.Equal(before, after) {
			t.Fatal("context revision changed")
		}
		return s
	}
	a := load("first", "abc", zip.Store)
	b := load("second", "abc", zip.Deflate)
	c := load("second", "abd", zip.Deflate)
	if len(a.PackageDigest) != 71 || a.PackageDigest != b.PackageDigest || a.PackageDigest == c.PackageDigest {
		t.Fatalf("identity mismatch: %q %q %q", a.PackageDigest, b.PackageDigest, c.PackageDigest)
	}
	if err := os.WriteFile(filepath.Join(a.Dir, "SKILL.md"), []byte("changed"), 0600); err != nil {
		t.Fatal(err)
	}
	if got := snapshotSkillPackage(a).PackageDigest; got != "" {
		t.Fatalf("stale source attributed: %s", got)
	}
}

func TestSkillPackageRejectsAmbiguousMembers(t *testing.T) {
	for _, name := range []string{"ROOT/SKILL.md", "root/SKILL.md", "root/../other", "outside.txt", "root/aux.txt", "root/./note", "root/a."} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			rr, _ := uploadZip(t, dir, "review.zip", buildZip(t, zipFile{name: "root/SKILL.md", body: zhSkillMD}, zipFile{name: name, body: "fixture"}))
			if rr.Code != 400 {
				t.Fatalf("accepted invalid member: %s %d", name, rr.Code)
			}
			entries, err := os.ReadDir(dir)
			if err != nil || len(entries) != 0 {
				t.Fatal("partial installation")
			}
		})
	}
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	h := &zip.FileHeader{Name: "link"}
	h.SetMode(os.ModeSymlink | 0777)
	if _, err := zw.CreateHeader(h); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := newSkillZipReader(buf.Bytes()); err == nil {
		t.Fatal("accepted link")
	}
}

func TestMaintainerReviewSkills(t *testing.T) {
	reg, err := skill.LoadDir(filepath.Join("..", "scripts", "maintenance_review", "skills"))
	if err != nil {
		t.Fatal(err)
	}
	if len(reg.List()) != 2 {
		t.Fatalf("expected two maintainer documents, got %d", len(reg.List()))
	}
	for _, name := range []string{"evidence-change-review", "skill-change-review"} {
		s, ok := reg.Get(name)
		if !ok || s.Description == "" || strings.TrimSpace(s.Instructions) == "" || len(s.MCPs) != 0 {
			t.Fatalf("invalid maintainer document %s", name)
		}
		if _, err := os.Stat(filepath.Join("..", "skills", name)); !os.IsNotExist(err) {
			t.Fatalf("%s unexpectedly installed", name)
		}
	}
}

func TestSkillPackageMemberBudget(t *testing.T) {
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	for i := 0; i <= 2*maxSkillEntries; i++ {
		if _, err := zw.Create(fmt.Sprintf("dir%d/", i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := newSkillZipReader(buf.Bytes()); err == nil {
		t.Fatal("unbounded central-directory entries accepted")
	}
	names := packageNames{}
	for i := 0; i < maxSkillEntries; i++ {
		if _, err := names.add(fmt.Sprintf("p%d/f", i), false); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := names.add("extra/leaf", false); err == nil {
		t.Fatal("implicit parents did not count towards budget")
	}
}
