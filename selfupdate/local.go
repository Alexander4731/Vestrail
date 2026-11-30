package selfupdate

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
)

// StageLocal verifies a release zip and its adjacent SHA256SUMS and
// SHA256SUMS.sig files before extracting or executing the candidate.
// The launcher installs the staged binary at the next normal start.
func StageLocal(zipPath, tag, currentVersion string) error {
	if err := requireNewerVersion(currentVersion, tag); err != nil {
		return err
	}
	if err := releaseKeyConfigured(); err != nil {
		return err
	}
	name := AssetName(tag, runtime.GOOS, runtime.GOARCH)
	if filepath.Base(zipPath) != name {
		return fmt.Errorf("离线发布包名称应为 %s", name)
	}
	p, err := ResolvePaths()
	if err != nil {
		return err
	}
	lock, err := AcquireInstallLock(p.Dir)
	if err != nil {
		return err
	}
	defer lock.Close()
	dir := filepath.Dir(zipPath)
	manifest, err := readLocalReleaseAsset(dir, sumsAsset, maxReleaseManifestBytes)
	if err != nil {
		return err
	}
	signature, err := readLocalReleaseAsset(dir, signatureAsset, 256)
	if err != nil {
		return err
	}
	if err := verifyReleaseSignature(Repo, tag, manifest, signature); err != nil {
		return err
	}
	want, ok := parseSums(string(manifest))[name]
	if !ok {
		return fmt.Errorf("%s 未收录 %s", sumsAsset, name)
	}
	// Copy the bytes being hashed so extraction uses the exact verified input.
	input, err := os.Open(zipPath)
	if err != nil {
		return err
	}
	defer input.Close()
	copyFile, err := os.CreateTemp(p.Dir, ".vestrail-local-release-*.zip")
	if err != nil {
		return err
	}
	defer os.Remove(copyFile.Name())
	hash := sha256.New()
	copyErr := copyReleaseArchive(io.MultiWriter(copyFile, hash), input)
	if err := errors.Join(copyErr, copyFile.Close()); err != nil {
		return err
	}
	if !strings.EqualFold(hex.EncodeToString(hash.Sum(nil)), want) {
		return errors.New("离线发布包 SHA256 不匹配")
	}
	proof := &signedRelease{Tag: tag, Archive: name, Manifest: manifest, Signature: signature}
	return stageVerifiedArchive(p, copyFile.Name(), currentVersion, tag, proof, func(Phase, int, string) {})
}

func readLocalReleaseAsset(dir, name string, limit int64) ([]byte, error) {
	file, err := os.Open(filepath.Join(dir, name))
	if err != nil {
		return nil, err
	}
	defer file.Close()
	raw, err := readReleaseFile(file, limit)
	if err != nil {
		return nil, fmt.Errorf("读取 %s: %w", name, err)
	}
	return raw, nil
}
