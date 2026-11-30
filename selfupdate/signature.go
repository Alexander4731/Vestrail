package selfupdate

import (
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"runtime"
	"strings"

	"github.com/Alexander4731/Vestrail/internal/privatefile"
)

const signatureAsset = "SHA256SUMS.sig"
const maxReleaseManifestBytes = 1 << 20
const binaryDigestPrefix = "# vestrail-binary "

// ReleasePublicKey is the base64-encoded Ed25519 public key configured at build time.
// Source builds without a release key retain the legacy online update contract.
var ReleasePublicKey string

func releaseKeyConfigured() error {
	key, err := base64.StdEncoding.DecodeString(ReleasePublicKey)
	if err != nil || len(key) != ed25519.PublicKeySize {
		return errors.New("未配置有效的 Ed25519 发布验签公钥")
	}
	return nil
}

type signedRelease struct {
	Tag       string
	Archive   string
	Manifest  []byte
	Signature []byte
}

func (release *signedRelease) verifyBinary(sum string) error {
	if err := verifyReleaseSignature(Repo, release.Tag, release.Manifest, release.Signature); err != nil {
		return err
	}
	rel := Release{TagName: release.Tag, Assets: []Asset{{Name: release.Archive}}}
	if _, ok := rel.PlatformAsset(runtime.GOOS, runtime.GOARCH); !ok {
		return errors.New("暂存清单的平台与当前系统不匹配")
	}
	var want string
	for line := range strings.SplitSeq(string(release.Manifest), "\n") {
		if entry, ok := strings.CutPrefix(line, binaryDigestPrefix); ok {
			if digest, listed := parseSums(entry)[release.Archive]; listed {
				if want != "" {
					return errors.New("签名清单重复列出暂存二进制")
				}
				want = digest
			}
		}
	}
	if want == "" || !strings.EqualFold(want, sum) {
		return errors.New("暂存二进制与签名清单的 SHA256 不匹配")
	}
	return nil
}

func verifyStagedSignature(p Paths, currentVersion, sum string) error {
	raw, err := readLocalReleaseAsset(p.Dir, filepath.Base(p.New)+".release.json", 2*maxReleaseManifestBytes)
	if err != nil {
		return err
	}
	var release signedRelease
	if err := json.Unmarshal(raw, &release); err != nil {
		return err
	}
	order, comparable := CompareVersions(currentVersion, release.Tag)
	if !comparable || order >= 0 {
		return errors.New("暂存版本必须比当前正式版本更新")
	}
	return release.verifyBinary(sum)
}

func storeStagedSignature(p Paths, release *signedRelease) error {
	raw, err := json.Marshal(release)
	if err != nil {
		return err
	}
	return privatefile.AtomicWrite(p.New+".release.json", raw, 0o600)
}

func verifyReleaseSignature(repo, tag string, manifest, signature []byte) error {
	key, err := base64.StdEncoding.DecodeString(ReleasePublicKey)
	if err != nil || len(key) != ed25519.PublicKeySize {
		return errors.New("发布验签公钥无效")
	}
	if _, ok := parseVersion(tag); !ok {
		return fmt.Errorf("无效的发布标签 %q", tag)
	}
	sig, err := base64.StdEncoding.DecodeString(strings.TrimSpace(string(signature)))
	if err != nil || len(sig) != ed25519.SignatureSize {
		return errors.New("发布签名格式无效")
	}
	payload := append([]byte("vestrail-release-v1\n"+repo+"\n"+tag+"\n"), manifest...)
	if !ed25519.Verify(key, payload, sig) {
		return errors.New("发布签名校验失败")
	}
	return nil
}

func readReleaseAsset(ctx context.Context, c *http.Client, rel *Release, name string, limit int64) ([]byte, error) {
	asset, ok := rel.FindAsset(name)
	if !ok {
		return nil, fmt.Errorf("该 Release 没有 %s", name)
	}
	body, err := get(ctx, c, asset.downloadURL())
	if err != nil {
		return nil, fmt.Errorf("下载 %s: %w", name, err)
	}
	defer body.Close()
	raw, err := readReleaseFile(body, limit)
	if err != nil {
		return nil, fmt.Errorf("读取 %s: %w", name, err)
	}
	return raw, nil
}

func readReleaseFile(r io.Reader, limit int64) ([]byte, error) {
	raw, err := io.ReadAll(io.LimitReader(r, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(raw)) > limit {
		return nil, errors.New("超出发布附件大小上限")
	}
	return raw, nil
}
