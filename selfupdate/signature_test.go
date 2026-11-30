package selfupdate

import (
	"crypto/ed25519"
	"encoding/base64"
	"runtime"
	"strings"
	"testing"
)

func TestReleaseSignatureBindsRepositoryTagAndManifest(t *testing.T) {
	key, privateKey, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	previousKey := ReleasePublicKey
	t.Cleanup(func() { ReleasePublicKey = previousKey })
	ReleasePublicKey = base64.StdEncoding.EncodeToString(key)
	manifest := []byte("release checksum fixture\n")
	payload := append([]byte("vestrail-release-v1\nowner/repo\nv1.2.3\n"), manifest...)
	signature := []byte(base64.StdEncoding.EncodeToString(ed25519.Sign(privateKey, payload)))
	if err := verifyReleaseSignature("owner/repo", "v1.2.3", manifest, signature); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, repo, tag string
		manifest        []byte
	}{
		{"other repository", "owner/other", "v1.2.3", manifest},
		{"other tag", "owner/repo", "v1.2.4", manifest},
		{"changed manifest", "owner/repo", "v1.2.3", []byte("other checksums\n")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := verifyReleaseSignature(tc.repo, tc.tag, tc.manifest, signature); err == nil {
				t.Fatal("verification accepted a different release")
			}
		})
	}
}

func TestStagedSignatureRequiresSignedBinaryDigestAndNewerTag(t *testing.T) {
	key, privateKey, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	previousKey := ReleasePublicKey
	t.Cleanup(func() { ReleasePublicKey = previousKey })
	ReleasePublicKey = base64.StdEncoding.EncodeToString(key)

	const tag = "v1.2.3"
	name := AssetName(tag, runtime.GOOS, runtime.GOARCH)
	binarySum := strings.Repeat("a", 64)
	zipSum := strings.Repeat("b", 64)
	manifest := []byte(zipSum + "  " + name + "\n" + binaryDigestPrefix + binarySum + "  " + name + "\n")
	payload := append([]byte("vestrail-release-v1\n"+Repo+"\n"+tag+"\n"), manifest...)
	proof := &signedRelease{
		Tag: tag, Archive: name, Manifest: manifest,
		Signature: []byte(base64.StdEncoding.EncodeToString(ed25519.Sign(privateKey, payload))),
	}
	p := testPaths(t)
	if err := storeStagedSignature(p, proof); err != nil {
		t.Fatal(err)
	}
	if err := verifyStagedSignature(p, "1.2.2", binarySum); err != nil {
		t.Fatal(err)
	}
	if err := verifyStagedSignature(p, "1.2.2", zipSum); err == nil {
		t.Fatal("zip digest was accepted as the binary digest")
	}
	if err := verifyStagedSignature(p, "1.2.4", binarySum); err == nil {
		t.Fatal("signed downgrade was accepted")
	}
}
