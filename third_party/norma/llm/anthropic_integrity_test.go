package llm

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
)

func TestAnthropicStreamCompletionBoundary(t *testing.T) {
	for _, tc := range []struct {
		name, tail string
		incomplete bool
	}{
		{"text EOF", "", true},
		{"bare stop", `data: {"type":"message_stop"}` + "\n\n", true},
		{"reason EOF", `data: {"type":"message_delta","delta":{"stop_reason":"end_turn"}}` + "\n\n", false},
		{"full", `data: {"type":"message_delta","delta":{"stop_reason":"end_turn"}}` + "\n\ndata: {\"type\":\"message_stop\"}\n\n", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				io.WriteString(w, "data: {\"type\":\"content_block_delta\",\"delta\":{\"type\":\"text_delta\",\"text\":\"partial\"}}\n\n"+tc.tail)
			}))
			defer srv.Close()
			p, err := NewProvider(Config{Format: FormatAnthropic, BaseURL: srv.URL, APIKey: "test", Model: "test"})
			if err != nil {
				t.Fatal(err)
			}
			var streamErr error
			for _, err := range p.Stream(context.Background(), CompletionRequest{Messages: []Message{UserText("go")}}) {
				if err != nil {
					streamErr = err
				}
			}
			if errors.Is(streamErr, io.ErrUnexpectedEOF) != tc.incomplete {
				t.Fatalf("error=%v incomplete=%v", streamErr, tc.incomplete)
			}
		})
	}
}

func TestAnthropicUsageCorrectionsAndPresence(t *testing.T) {
	p := anthropicStreamParser{}
	var total Usage
	frames := []string{
		`{"type":"message_start","message":{"usage":{"input_tokens":75761,"output_tokens":1}}}`,
		`{"type":"message_delta","usage":{"input_tokens":1659,"cache_read_input_tokens":20864,"output_tokens":9}}`,
		`{"type":"message_delta","usage":{"output_tokens":10}}`,
		`{"type":"message_delta","usage":{"cache_read_input_tokens":0,"output_tokens":10}}`,
	}
	want := []Usage{{InputTokens: 75761}, {InputTokens: 22523, CacheReadTokens: 20864, OutputTokens: 9}, {InputTokens: 22523, CacheReadTokens: 20864, OutputTokens: 10}, {InputTokens: 1659, OutputTokens: 10}}
	for i, frame := range frames {
		ev, _, err := p.parse(frame)
		if err != nil {
			t.Fatal(err)
		}
		ev.FoldUsage(&total)
		if total != want[i] {
			t.Fatalf("frame %d: got %+v want %+v", i, total, want[i])
		}
		ev.FoldUsage(&total)
		if total != want[i] {
			t.Fatal("repeated snapshot counted twice")
		}
	}
}

func TestRecordedAnthropicUsageSamples(t *testing.T) {
	raw, err := os.ReadFile("testdata/anthropic_usage_corrections.json")
	if err != nil {
		t.Fatal(err)
	}
	var samples []struct {
		Frames []struct {
			Event string          `json:"event"`
			Usage json.RawMessage `json:"usage"`
		} `json:"frames"`
		Final int `json:"final_input_total"`
		Cache int `json:"stored_cache_read"`
	}
	if err = json.Unmarshal(raw, &samples); err != nil {
		t.Fatal(err)
	}
	for i, sample := range samples {
		parser := anthropicStreamParser{}
		var total Usage
		for _, frame := range sample.Frames {
			payload := map[string]any{"type": frame.Event, "usage": frame.Usage}
			if frame.Event == "message_start" {
				payload = map[string]any{"type": frame.Event, "message": map[string]any{"usage": frame.Usage}}
			}
			data, _ := json.Marshal(payload)
			ev, _, err := parser.parse(string(data))
			if err != nil {
				t.Fatal(err)
			}
			ev.FoldUsage(&total)
		}
		if total.InputTokens != sample.Final || total.CacheReadTokens != sample.Cache {
			t.Fatalf("sample %d got %+v", i, total)
		}
	}
}
