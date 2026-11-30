package rootio

import (
	"crypto/rand"
	"errors"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
)

const MaxFileBytes = 2 << 20

var ErrUnsafePath = errors.New("路径必须位于根目录内且不能经过符号链接")
var ErrTooLarge = errors.New("文件超过大小上限")

// Parent walks one directory at a time. Comparing handles with lstat detects
// substitutions while opening each directory under the confined root.
func Parent(root *os.Root, path string, create bool) (*os.Root, string, error) {
	parts := strings.Split(filepath.ToSlash(path), "/")
	for _, part := range parts {
		if !plainName(part) {
			return nil, "", ErrUnsafePath
		}
	}
	current, err := root.OpenRoot(".")
	if err != nil {
		return nil, "", err
	}
	for _, part := range parts[:len(parts)-1] {
		if create {
			if err := current.Mkdir(part, 0o755); err != nil && !os.IsExist(err) {
				current.Close()
				return nil, "", err
			}
		}
		child, err := OpenDir(current, part)
		current.Close()
		if err != nil {
			return nil, "", err
		}
		current = child
	}
	return current, parts[len(parts)-1], nil
}

func plainName(name string) bool {
	return name != "." && filepath.IsLocal(name) && filepath.Base(name) == name &&
		(runtime.GOOS != "windows" || (!strings.Contains(name, ":") && strings.TrimRight(name, " .") == name))
}

func OpenDir(root *os.Root, name string) (*os.Root, error) {
	if !plainName(name) {
		return nil, ErrUnsafePath
	}
	before, err := root.Lstat(name)
	if err != nil {
		return nil, err
	}
	if !before.IsDir() || before.Mode()&(os.ModeSymlink|os.ModeIrregular) != 0 {
		return nil, ErrUnsafePath
	}
	child, err := root.OpenRoot(name)
	if err != nil {
		return nil, err
	}
	after, err := child.Stat(".")
	if err != nil || !os.SameFile(before, after) {
		child.Close()
		return nil, ErrUnsafePath
	}
	return child, nil
}

func OpenFile(root *os.Root, path string) (*os.File, os.FileInfo, error) {
	parent, name, err := Parent(root, path, false)
	if err != nil {
		return nil, nil, err
	}
	defer parent.Close()
	before, err := parent.Lstat(name)
	if err != nil {
		return nil, nil, err
	}
	if !before.Mode().IsRegular() {
		return nil, nil, ErrUnsafePath
	}
	file, err := parent.Open(name)
	if err != nil {
		return nil, nil, err
	}
	after, err := file.Stat()
	if err != nil || !after.Mode().IsRegular() || !os.SameFile(before, after) {
		file.Close()
		return nil, nil, ErrUnsafePath
	}
	return file, after, nil
}

func ReadFile(root *os.Root, path string, limit int64) ([]byte, error) {
	file, info, err := OpenFile(root, path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	if info.Size() > limit {
		return nil, ErrTooLarge
	}
	data, err := io.ReadAll(io.LimitReader(file, limit+1))
	if err == nil && int64(len(data)) > limit {
		return nil, ErrTooLarge
	}
	return data, err
}

func WriteFile(root *os.Root, path string, data []byte, mode os.FileMode) error {
	if len(data) > MaxFileBytes {
		return ErrTooLarge
	}
	parent, name, err := Parent(root, path, true)
	if err != nil {
		return err
	}
	defer parent.Close()
	if info, err := parent.Lstat(name); err == nil && !info.Mode().IsRegular() {
		return ErrUnsafePath
	} else if err != nil && !os.IsNotExist(err) {
		return err
	}
	temp := ".write-" + rand.Text()
	file, err := parent.OpenFile(temp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, mode)
	if err != nil {
		return err
	}
	defer parent.Remove(temp)
	_, err = file.Write(data)
	if err = errors.Join(err, file.Close()); err != nil {
		return err
	}
	return parent.Rename(temp, name)
}
