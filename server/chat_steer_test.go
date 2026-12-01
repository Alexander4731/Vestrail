package server

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Alexander4731/Vestrail/agent"
	"github.com/Autumn-27/norma/llm"
)

func TestConversationInterjectionReachesLiveModel(t *testing.T) {
	s, _ := newRetestServer(t)
	entered, release := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	var sawGuide atomic.Bool
	setRetestProvider(s, retestProvider{complete: func(ctx context.Context, req llm.CompletionRequest) (llm.Message, string, llm.Usage, error) {
		if calls.Add(1) == 1 {
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
				return llm.Message{}, "", llm.Usage{}, ctx.Err()
			}
		} else {
			for _, m := range req.Messages {
				if strings.Contains(m.Text(), "fixture-live-guide") {
					sawGuide.Store(true)
				}
			}
		}
		return llm.Message{Role: llm.RoleAssistant, Content: []llm.ContentBlock{llm.TextBlock("fixture response")}}, "end_turn", llm.Usage{}, nil
	}})
	c, err := s.m.pg.CreateConversation("auto", "interjection fixture", nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = s.m.pg.Exec(`DELETE FROM conversations WHERE id=$1`, c.ID) })
	w := retestRequest(s.pgSendConversationMessage, http.MethodPost, c.ID, `{"message":"first"}`)
	if w.Code != 202 {
		t.Fatalf("first=%d %s", w.Code, w.Body)
	}
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("model did not start")
	}
	w = retestRequest(s.pgSendConversationMessage, http.MethodPost, c.ID, `{"message":"fixture-live-guide"}`)
	close(release)
	if w.Code != 202 || !strings.Contains(w.Body.String(), "steered") {
		t.Fatalf("interjection=%d %s", w.Code, w.Body)
	}
	waitRetestIdle(t, s)
	if !sawGuide.Load() || calls.Load() != 2 {
		t.Fatalf("guide=%v model_calls=%d", sawGuide.Load(), calls.Load())
	}
	var detail string
	if err := s.m.pg.QueryRow(`SELECT detail FROM conversation_activities WHERE conversation_id=$1 AND kind='user' ORDER BY id DESC LIMIT 1`, c.ID).Scan(&detail); err != nil || !strings.Contains(detail, `"interjection":true`) {
		t.Fatalf("persisted guide=%s err=%v", detail, err)
	}
}

func TestChatClosingHandoffAndSegmentIsolation(t *testing.T) {
	s := &Server{ctx: t.Context()}
	turn, first, fresh, err := s.admitChat("task", 2, "first")
	if err != nil || !fresh {
		t.Fatal(err)
	}
	close(first.ready)
	if _, _, _, err = s.admitChat("task", 3, "wrong segment"); err == nil {
		t.Fatal("cross-segment steer accepted")
	}
	var got []string
	err = s.runChatTurns("task", turn, func(ctx context.Context, message string) error {
		got = append(got, message)
		if len(got) == 1 {
			if guide := s.drainChat(turn, true); guide != "" {
				t.Fatal(guide)
			}
			_, next, fresh, err := s.admitChat("task", 2, "late guide")
			if err != nil || fresh {
				t.Fatal("closing barrier lost the active turn", err)
			}
			close(next.ready)
		}
		return nil
	})
	if err != nil || strings.Join(got, "|") != "first|late guide" {
		t.Fatalf("turns=%v error=%v", got, err)
	}
	if len(s.chatBusy) != 0 || len(s.chatTurns) != 0 {
		t.Fatal("mailbox retained after handoff")
	}
}

func TestChatConcurrentAdmissionDeliversEachMessageOnce(t *testing.T) {
	s := &Server{ctx: t.Context()}
	turn, first, _, _ := s.admitChat("task", 0, "initial")
	close(first.ready)
	_ = s.drainChat(turn, false)
	var wg sync.WaitGroup
	for i := range maxChatSteers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, input, _, err := s.admitChat("task", 0, fmt.Sprint(i))
			if err != nil {
				t.Error(err)
				return
			}
			close(input.ready)
		}()
	}
	wg.Wait()
	if _, _, _, err := s.admitChat("task", 0, "overflow"); err == nil {
		t.Fatal("queue limit bypassed")
	}
	messages := strings.Split(s.drainChat(turn, true), "\n\n")
	seen := map[string]bool{}
	for _, message := range messages {
		if seen[message] {
			t.Fatal("duplicate", message)
		}
		seen[message] = true
	}
	if len(seen) != maxChatSteers {
		t.Fatalf("received=%d", len(seen))
	}
	s.finishTaskChat("task", turn.cancel)
}

func TestChatStopOnlyCancelsCurrentTurn(t *testing.T) {
	s := &Server{ctx: t.Context()}
	turn, input, _, _ := s.admitChat("task", 0, "initial")
	close(input.ready)
	if !s.cancelTaskChat("task", agent.AbortChatStoppedByUser) || turn.ctx.Err() == nil {
		t.Fatal("stop missed active turn")
	}
	s.finishTaskChat("task", turn.cancel)
}
