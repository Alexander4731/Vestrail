package db

import "testing"

// Kept independent of new symbols so the identical test also runs on baseline.
func TestHTMLSpecHeartbeat(t *testing.T) {
	for _, tc := range []struct{ input, want int }{{0, 180}, {-1, 180}, {1, 60}, {60, 60}, {120, 120}, {600, 600}} {
		if got := normalizeHeartbeat(tc.input); got != tc.want {
			t.Errorf("heartbeat(%d)=%d; want %d seconds", tc.input, got, tc.want)
		}
	}
}
