package server

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestJSONWriteReturns413ForOversizedBody(t *testing.T) {
	for name, body := range map[string]string{
		"large value":    `{"provider":"` + strings.Repeat("x", maxJSONBodyBytes) + `"}`,
		"trailing space": `{}` + strings.Repeat(" ", maxJSONBodyBytes),
	} {
		t.Run(name, func(t *testing.T) {
			request := httptest.NewRequest(http.MethodPost, "/api/llm/test", strings.NewReader(body))
			request.ContentLength = -1
			response := httptest.NewRecorder()
			(&Server{}).testLLM(response, request)
			if response.Code != http.StatusRequestEntityTooLarge {
				t.Fatalf("status %d, want 413", response.Code)
			}
		})
	}
}

func TestJSONBodyKeepsRouteLimitAndEmptyBodyContract(t *testing.T) {
	var value struct{ Enabled bool }
	request := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{"Enabled":true}`))
	response := httptest.NewRecorder()
	err := decodeLimited(response, request, &value, 8, false)
	var tooLarge *http.MaxBytesError
	if !errors.As(err, &tooLarge) || tooLarge.Limit != 8 {
		t.Fatalf("error %v, want route-specific size violation", err)
	}
	request = httptest.NewRequest(http.MethodPost, "/", strings.NewReader(" \r\n"))
	if err := decode(response, request, &value); !errors.Is(err, io.EOF) {
		t.Fatalf("empty optional body returned %v", err)
	}
}
