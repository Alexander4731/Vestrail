package kernel

import "testing"

func TestFreshTokensExcludesCacheReadAndClampsAnomalies(t *testing.T) {
	// Normalized input already includes the 100 cache-creation tokens.
	if got := FreshTokens(10000, 300, 9200, 100); got != 1100 {
		t.Fatalf("expected 1100 fresh tokens, got %d", got)
	}
	// Gateway bug where cache_read_tokens > input_tokens must clamp at 0 fresh input, never negative!
	if got := FreshTokens(500, 200, 9999, 0); got != 200 {
		t.Fatalf("expected clamped 200 fresh tokens, got %d", got)
	}
}
