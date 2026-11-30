package selfupdate

import (
	"io"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
)

func TestOnlineUpdateRequiresKeyBeforeDownload(t *testing.T) {
	previous := ReleasePublicKey
	ReleasePublicKey = ""
	t.Cleanup(func() { ReleasePublicKey = previous })
	client := &http.Client{Transport: updateTransportFunc(func(_ *http.Request) (*http.Response, error) {
		t.Fatal("the network was contacted without a valid release key")
		return nil, nil
	})}
	_, proof, err := fetchSums(t.Context(), client, &Release{TagName: "v2.0.0"})
	if err == nil || proof != nil {
		t.Fatalf("unsigned manifest was accepted: %v", err)
	}
}

func TestArchiveStagingRejectsNonForwardVersionBeforeExtraction(t *testing.T) {
	dir := t.TempDir()
	p := pathsForExecutable(filepath.Join(dir, "vestrail"))
	for _, tag := range []string{"v2.0.0", "v1.9.0", "unknown"} {
		err := stageVerifiedArchive(p, filepath.Join(dir, "missing.zip"), "v2.0.0", tag, nil, func(Phase, int, string) {
			t.Fatal("staging advanced to extraction")
		})
		if err == nil || !strings.Contains(err.Error(), "必须比当前") {
			t.Fatalf("staging %s: %v", tag, err)
		}
	}
	if err := copyReleaseArchive(io.Discard, strings.NewReader("fixture")); err != nil {
		t.Fatal(err)
	}
}
