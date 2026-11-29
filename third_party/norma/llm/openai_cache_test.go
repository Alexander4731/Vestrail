package llm

import "testing"

func TestOpenAIDomesticGatewayCacheHitTokens(t *testing.T) {
	raw := []byte(`{
		"choices":[{"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],
		"usage":{"prompt_tokens":1000,"completion_tokens":50,"prompt_cache_hit_tokens":850}
	}`)
	_, _, usage, err := parseOpenAIResponse(raw)
	if err != nil {
		t.Fatalf("parseOpenAIResponse: %v", err)
	}
	if usage.InputTokens != 1000 || usage.OutputTokens != 50 || usage.CacheReadTokens != 850 {
		t.Fatalf("unexpected usage: %+v", usage)
	}

	_, _, frameUsage, ok := parseOpenAIFrame(`{"choices":[],"usage":{"prompt_tokens":2000,"completion_tokens":100,"cache_read_input_tokens":1800,"cache_creation_input_tokens":150}}`, map[int]bool{})
	if !ok || frameUsage.CacheReadTokens != 1800 || frameUsage.CacheWriteTokens != 150 {
		t.Fatalf("unexpected frame usage: ok=%v %+v", ok, frameUsage)
	}
}
