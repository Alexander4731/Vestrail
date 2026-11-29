package llmpool

import (
	"context"
	"github.com/Autumn-27/norma/llm"
	"testing"
)

func TestRegressionCoolingCandidatesMustNotReceiveRequests(t *testing.T) {
	a := okProv("a", "unexpected")
	health := NewRegistry(nil, nil)
	health.TripSlot(1, "ma", "model unavailable", true)
	pool := New([]*Member{member(1, "a", 1, a)}, health)
	_, _, _, _ = pool.Complete(context.Background(), llm.CompletionRequest{})
	if a.calls != 0 {
		t.Fatalf("cooling candidate received %d request(s)", a.calls)
	}
}

func TestRegressionMessageStartAloneDoesNotCommitOutput(t *testing.T) {
	a, b := failProv("a", 503), okProv("b", "recovered")
	a.events = [][]llm.StreamEvent{{{Type: llm.SEMessageStart}}}
	pool := New([]*Member{member(1, "a", 2, a), member(2, "b", 1, b)}, NewRegistry(nil, nil))
	content, err := drain(pool.Stream(context.Background(), llm.CompletionRequest{}))
	if err != nil || content != "recovered" {
		t.Fatalf("pre-output failure did not fail over: backup calls=%d, err=%v", b.calls, err)
	}
}

func TestRegressionHealthyWindowOversizeUsesLargestHealthyInsteadOfFakeCooling(t *testing.T) {
	cooled, small, largest := okProv("cooled", "bad"), okProv("small", "small"), okProv("largest", "ok")
	health := NewRegistry(nil, nil)
	health.TripSlot(1, "m1", "down", true)
	m1 := member(1, "cooled", 3, cooled)
	m1.Model, m1.WindowTokens = "m1", 200
	m2 := member(2, "small", 2, small)
	m2.Model, m2.WindowTokens = "m2", 10
	m3 := member(3, "largest", 1, largest)
	m3.Model, m3.WindowTokens = "m3", 20
	pool := New([]*Member{m1, m2, m3}, health)
	req := llm.CompletionRequest{System: []string{"这是一段超过粗略字节估算阈值的中文系统提示词内容，用于验证不会误判为冷却中而死循环等待"}}
	msg, _, _, err := pool.Complete(context.Background(), req)
	if err != nil || msg.Text() != "ok" || cooled.calls != 0 || small.calls != 0 || largest.calls != 1 {
		t.Fatalf("unexpected routing: err=%v text=%q cooled=%d small=%d largest=%d", err, msg.Text(), cooled.calls, small.calls, largest.calls)
	}
}
