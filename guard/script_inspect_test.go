package guard

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestEnrichBashDescriptionWithScripts(t *testing.T) {
	dir := t.TempDir()
	sub := filepath.Join(dir, "i1292")
	if err := os.MkdirAll(sub, 0o755); err != nil {
		t.Fatal(err)
	}
	scriptPath := filepath.Join(sub, "p_secondary.py")
	scriptBody := "tests = [('POST', 'api/cluster/restoreFactorySettings', '{}')]\n"
	if err := os.WriteFile(scriptPath, []byte(scriptBody), 0o600); err != nil {
		t.Fatal(err)
	}
	// Outside file must never be read via traversal.
	outside := filepath.Join(filepath.Dir(dir), "secret_outside.py")
	_ = os.WriteFile(outside, []byte("OUTSIDE_SECRET"), 0o600)
	t.Cleanup(func() { _ = os.Remove(outside) })

	cmdJSON, _ := json.Marshal(map[string]string{
		"command": "cd i1292; python p_secondary.py 2>&1",
	})
	enriched, err := enrichBashDescriptionWithScripts(dir, cmdJSON)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(enriched), "restoreFactorySettings") {
		t.Fatalf("expected referenced script body in enriched description, got %s", string(enriched))
	}

	firstScript := filepath.Join(dir, "note.py")
	if err := os.WriteFile(firstScript, []byte("# local report"), 0o600); err != nil {
		t.Fatal(err)
	}
	scripts, err := collectReferencedScripts(dir, "python note.py; cd i1292; python p_secondary.py")
	if err != nil || len(scripts) != 2 || scripts[0].Path != "note.py" || scripts[1].Path != "i1292/p_secondary.py" {
		t.Fatalf("expected both scripts in execution order, got %+v: %v", scripts, err)
	}

	traversalJSON, _ := json.Marshal(map[string]string{
		"command": "python ../secret_outside.py",
	})
	travEnriched, err := enrichBashDescriptionWithScripts(dir, traversalJSON)
	if err == nil || strings.Contains(string(travEnriched), "OUTSIDE_SECRET") {
		t.Fatalf("traversal script outside workingDir must never be read: %s", string(travEnriched))
	}
}
