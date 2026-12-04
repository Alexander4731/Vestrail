package server

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"

	"github.com/Autumn-27/norma/skill"
	"golang.org/x/text/cases"
	"golang.org/x/text/unicode/norm"
)

type packagePath struct {
	name          string
	dir, explicit bool
}
type packageNames map[string]packagePath

// Track implicit parents as well: "A/x" and "a/y" cannot identify the same
// portable package. Repeated explicit directory records are ambiguous too.
func (names packageNames) add(name string, dir bool) (string, error) {
	clean, msg := skillRelPath(name)
	if msg != "" || clean != name || !fs.ValidPath(name) {
		return "", fmt.Errorf("压缩包含非法路径 %q", name)
	}
	normalized := norm.NFC.String(name)
	for n := name; n != "."; n = path.Dir(n) {
		base := path.Base(n)
		if strings.HasSuffix(base, ".") || strings.HasSuffix(base, " ") || !filepath.IsLocal(base) || windowsDeviceName(base) {
			return "", fmt.Errorf("non-portable package path %q", name)
		}
		key := cases.Fold().String(norm.NFC.String(n))
		isDir := n != name || dir
		prev, exists := names[key]
		explicit := n == name
		if exists && (prev.name != n || prev.dir != isDir || prev.explicit && explicit) {
			return "", fmt.Errorf("ambiguous package path %q", n)
		}
		names[key] = packagePath{n, isDir, explicit || prev.explicit}
		if len(names) > 2*maxSkillEntries {
			return "", errors.New("skill package exceeds entry limit")
		}
	}
	return normalized, nil
}

func windowsDeviceName(name string) bool {
	base, _, _ := strings.Cut(strings.ToUpper(name), ".")
	base = strings.TrimRight(base, " ")
	switch base {
	case "AUX", "CON", "PRN", "NUL", "CONIN$", "CONOUT$":
		return true
	}
	for _, prefix := range []string{"COM", "LPT"} {
		if digit, ok := strings.CutPrefix(base, prefix); ok && digit != "" && strings.Contains("123456789¹²³", digit) && len([]rune(digit)) == 1 {
			return true
		}
	}
	return false
}

type packageFile struct {
	path   string
	size   int64
	digest [32]byte
}

// This identity describes a snapshot at registry construction, not a signature
// or a promise that a separately opened attachment remains unchanged later.
func snapshotSkillPackage(s skill.Skill) skill.Skill {
	if s.SourceDigest != ([sha256.Size]byte{}) {
		s.PackageDigest, _ = skillPackageDigest(s.Dir, s.SourceDigest)
	}
	return s
}

func skillPackageDigest(dir string, source [32]byte) (string, error) {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return "", err
	}
	defer root.Close()
	changed := errors.New("skill package changed during snapshot")
	same := func(a, b fs.FileInfo) bool {
		return os.SameFile(a, b) && a.ModTime().Equal(b.ModTime()) && a.Size() == b.Size() && a.Mode() == b.Mode()
	}
	names := packageNames{}
	observed := map[string]fs.FileInfo{}
	var files []packageFile
	var total int64
	seenSource := false
	err = fs.WalkDir(root.FS(), ".", func(name string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		info, err := root.Lstat(filepath.FromSlash(name))
		if err != nil {
			return err
		}
		observed[name] = info
		if name == "." {
			return nil
		}
		p, err := names.add(name, info.IsDir())
		if err != nil {
			return err
		}
		if len(observed) > 2*maxSkillEntries+1 {
			return errors.New("skill package exceeds entry limit")
		}
		if info.IsDir() {
			return nil
		}
		if !info.Mode().IsRegular() || info.Size() > maxSkillFileBytes || len(files) >= maxSkillEntries {
			return errors.New("unsupported skill package member")
		}
		total += info.Size()
		if total > maxSkillTotalBytes {
			return errors.New("skill package exceeds byte limit")
		}
		f, err := root.Open(filepath.FromSlash(name))
		if err != nil {
			return err
		}
		defer f.Close()
		openInfo, err := f.Stat()
		if err != nil || !same(info, openInfo) {
			return changed
		}
		h := sha256.New()
		n, err := io.Copy(h, io.LimitReader(f, info.Size()+1))
		if err != nil {
			return err
		}
		if n != info.Size() {
			return changed
		}
		var digest [32]byte
		copy(digest[:], h.Sum(nil))
		if name == "SKILL.md" {
			if digest != source {
				return changed
			}
			seenSource = true
		}
		files = append(files, packageFile{p, n, digest})
		return nil
	})
	if err != nil {
		return "", err
	}
	if !seenSource {
		return "", errors.New("skill source unavailable")
	}
	for name, before := range observed {
		now, err := root.Lstat(filepath.FromSlash(name))
		if err != nil || !same(before, now) {
			return "", changed
		}
	}
	if now, err := os.Lstat(dir); err != nil || !same(observed["."], now) {
		return "", changed
	}
	sort.Slice(files, func(i, j int) bool { return files[i].path < files[j].path })
	h := sha256.New()
	io.WriteString(h, "vestrail:skill-package:v1\x00")
	for _, f := range files {
		h.Write(binary.BigEndian.AppendUint64(nil, uint64(len(f.path))))
		io.WriteString(h, f.path)
		h.Write(binary.BigEndian.AppendUint64(nil, uint64(f.size)))
		h.Write(f.digest[:])
	}
	return "sha256:" + hex.EncodeToString(h.Sum(nil)), nil
}
