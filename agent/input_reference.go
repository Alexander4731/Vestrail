package agent

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/Alexander4731/Vestrail/kernel"
)

// Directories are mutable context. They never contribute verified output evidence.
func VerifyInputReference(ctx context.Context, dir string, ref kernel.ArtifactRef) (kernel.ArtifactRef, []kernel.EvidenceBatch, error) {
	if ref.PathType != "directory" {
		return VerifyArtifact(ctx, dir, ref)
	}
	if err := ctx.Err(); err != nil {
		return ref, nil, err
	}
	path := ref.Path
	if !filepath.IsAbs(path) {
		if dir == "" || !filepath.IsLocal(path) {
			return ref, nil, fmt.Errorf("输入目录必须提供可定位的路径")
		}
		path = filepath.Join(dir, path)
	}
	f, err := os.Open(path)
	if err != nil {
		return ref, nil, fmt.Errorf("输入目录不可读: %s: %w", path, err)
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return ref, nil, err
	}
	if !info.IsDir() {
		return ref, nil, fmt.Errorf("输入路径不是目录: %s", path)
	}
	if _, err := f.Readdirnames(1); err != nil && err != io.EOF {
		return ref, nil, fmt.Errorf("无法读取目录: %w", err)
	}
	ref.Path, ref.Valid, ref.Digest, ref.Size = path, true, "", 0
	return ref, nil, nil
}
