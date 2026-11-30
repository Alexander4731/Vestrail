package server

import (
	"bytes"
	"fmt"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/Alexander4731/Vestrail/agent"
)

func TestSavedCredentialsStayOnConfiguredTarget(t *testing.T) {
	saved := agent.ConfigFrom("openai", "before", "https://provider.example/v1/", "fixture", "http://proxy.example:8080")
	for _, tc := range []struct {
		provider, endpoint, proxy string
		match                     bool
	}{
		{"openai", "https://provider.example/v1/chat/completions", "http://proxy.example:8080", true},
		{"openai", "https://other.example/v1", "http://proxy.example:8080", false},
		{"openai", "https://provider.example/v1", "", false},
		{"anthropic", "https://provider.example/v1", "http://proxy.example:8080", false},
	} {
		cfg := agent.ConfigFrom(tc.provider, "after", tc.endpoint, "", tc.proxy)
		if got := mustMatchSavedTarget(cfg, saved); got != tc.match {
			t.Fatalf("matches %s %s %s: got %v, want %v", tc.provider, tc.endpoint, tc.proxy, got, tc.match)
		}
	}
	s := &Server{llmCfg: saved}
	body := strings.NewReader(`{"provider":"openai","base_url":"https://other.example/v1"}`)
	rec := httptest.NewRecorder()
	s.setLLM(rec, httptest.NewRequest(http.MethodPost, "/", body))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("changed target: status=%d body=%s", rec.Code, rec.Body)
	}
}

func TestRenderTemplateExpandsSourceOnly(t *testing.T) {
	template := "show {name} {suffix} {missing}"
	args := map[string]any{"name": "O'Connor {suffix}", "suffix": "report"}
	want := "show " + shellQuote("O'Connor {suffix}") + " 'report' {missing}"
	for range 32 {
		if got := renderTemplate(template, args, shellQuote); got != want {
			t.Fatalf("rendered %q, want %q", got, want)
		}
	}
	if got := shellQuote("O'Connor"); got != "'O'\\''Connor'" {
		t.Fatalf("quote = %q", got)
	}
}

func TestWorkerSlotCannotReviveAfterTakingExit(t *testing.T) {
	for range 250 {
		slot := &workerSlot{}
		slot.state.Store(slotDraining)
		var wg sync.WaitGroup
		var revived, exiting bool
		wg.Go(func() { revived = slot.state.CompareAndSwap(slotDraining, slotActive) })
		wg.Go(func() { exiting = slot.beginDrainExit() })
		wg.Wait()
		if revived == exiting {
			t.Fatalf("expected exactly one transition, state=%d", slot.state.Load())
		}
		if exiting && slot.state.CompareAndSwap(slotDraining, slotActive) {
			t.Fatal("an exiting slot was revived")
		}
	}
}

func TestSessionChatUploadKeepsBothSameNameFiles(t *testing.T) {
	s := &Server{m: &Manager{dir: t.TempDir()}}
	for i := range 2 {
		var body bytes.Buffer
		form := multipart.NewWriter(&body)
		file, err := form.CreateFormFile("file", "note.txt")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := fmt.Fprintf(file, "note %d", i); err != nil {
			t.Fatal(err)
		}
		if err := form.Close(); err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequest(http.MethodPost, "/api/chat/upload?scope=session&id=fixture", &body)
		req.Header.Set("Content-Type", form.FormDataContentType())
		rec := httptest.NewRecorder()
		s.chatUpload(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("request %d: %d %s", i, rec.Code, rec.Body)
		}
	}
	for i, name := range []string{"note.txt", "note-1.txt"} {
		path := filepath.Join(s.m.dir, "sessions", "fixture", "uploads", name)
		if raw, err := os.ReadFile(path); err != nil || string(raw) != fmt.Sprintf("note %d", i) {
			t.Fatalf("%s: %q, %v", name, raw, err)
		}
	}
}
