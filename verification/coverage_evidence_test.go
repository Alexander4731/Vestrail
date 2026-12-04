package verification

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"testing"

	"github.com/Alexander4731/Vestrail/db"
	"github.com/Alexander4731/Vestrail/traffic"
)

func TestHSTSPredicateRejectsCredentialBearingBodies(t *testing.T) {
	for _, tc := range []struct {
		name string
		head string
		size int64
	}{
		{"recorded body", "Content-Length: 12\n", 12},
		{"declared body", "Content-Length: 12\n", 0},
		{"chunked body", "Transfer-Encoding: chunked\n", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			exchange := traffic.EvidenceExchange{
				URL: "https://fixture.invalid/", Status: 200, ReqLen: tc.size,
				ReqHead:  "GET / HTTP/1.1\nHost: fixture.invalid\n" + tc.head,
				RespHead: "HTTP/1.1 200 OK\nStrict-Transport-Security: max-age=123\n",
			}
			outcome, reason := observeHSTS(db.CoverageCheckSpec{TargetRef: "https://fixture.invalid", PrincipalRef: "anonymous"}, exchange)
			if outcome != "" || reason == "" {
				t.Fatalf("credential-bearing request accepted as anonymous: outcome=%q reason=%q", outcome, reason)
			}
		})
	}
}

func coverageDigestFixture(request, response []byte) (traffic.EvidenceExchange, string, string) {
	exchange := traffic.EvidenceExchange{
		URL: "https://fixture.invalid/", ReqHead: "GET / HTTP/1.1\r\nHost: fixture.invalid\r\n",
		RespHead: "HTTP 200\nContent-Type: text/plain\n", Request: bytes.NewReader(request), Response: bytes.NewReader(response),
		ReqLen: int64(len(request)), RespLen: int64(len(response)),
		ReqHash: fmt.Sprintf("%x", sha256.Sum256(request)), RespHash: fmt.Sprintf("%x", sha256.Sum256(response)),
	}
	receipt := "=== REQUEST ===\n" + exchange.ReqHead + "\n" + string(request) + "\n\n=== RESPONSE ===\n" + exchange.RespHead + "\n" + string(response)
	evidence := exchange.URL + "\n" + exchange.ReqHead + "\n" + exchange.RespHead + string(request) + string(response)
	return exchange, fmt.Sprintf("%x", sha256.Sum256([]byte(receipt))), fmt.Sprintf("%x", sha256.Sum256([]byte(evidence)))
}

func TestCoverageEvidenceDigestExactBytes(t *testing.T) {
	for _, tc := range []struct {
		name              string
		request, response []byte
	}{
		{"empty", nil, nil},
		{"binary and Unicode", []byte{0, 0xff, '\r', '\n'}, []byte("中文正文\r\n\n=== REQUEST ===\n")},
		{"maximum response", nil, bytes.Repeat([]byte("x"), int(maxBodyBytes))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			exchange, receipt, expected := coverageDigestFixture(tc.request, tc.response)
			digest, reason, err := coverageEvidenceDigest(t.Context(), exchange, receipt)
			if err != nil || reason != "" || digest != expected {
				t.Fatalf("digest=%q expected=%q reason=%q err=%v", digest, expected, reason, err)
			}
		})
	}
}

func TestCoverageEvidenceDigestRejectsChangedOrIncompleteBodies(t *testing.T) {
	for _, tc := range []struct {
		name           string
		change         func(*traffic.EvidenceExchange)
		receiptChanged bool
	}{
		{"truncated response", func(e *traffic.EvidenceExchange) { e.RespLen++ }, false},
		{"extra byte", func(e *traffic.EvidenceExchange) { e.RespLen-- }, false},
		{"wrong body digest", func(e *traffic.EvidenceExchange) { e.RespHash = "wrong" }, false},
		{"negative body size", func(e *traffic.EvidenceExchange) { e.RespLen = -1 }, false},
		{"over body limit", func(e *traffic.EvidenceExchange) { e.RespLen = maxBodyBytes + 1 }, false},
		{"different receipt", func(e *traffic.EvidenceExchange) {}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			exchange, receipt, _ := coverageDigestFixture(nil, []byte("test body"))
			tc.change(&exchange)
			if tc.receiptChanged {
				receipt = "wrong"
			}
			digest, reason, err := coverageEvidenceDigest(t.Context(), exchange, receipt)
			if err != nil || digest != "" || reason == "" {
				t.Fatalf("invalid body or receipt accepted: digest=%q reason=%q err=%v", digest, reason, err)
			}
		})
	}
}

type coverageFailingReader struct{ err error }

func (r coverageFailingReader) Read([]byte) (int, error) { return 0, r.err }

type coverageCancellingReader struct {
	cancel context.CancelFunc
	reads  int
}

func (r *coverageCancellingReader) Read(body []byte) (int, error) {
	r.reads++
	r.cancel()
	body[0] = 'x'
	return 1, nil
}

func TestCoverageEvidenceDigestPropagatesReadAndCancellationErrors(t *testing.T) {
	exchange, receipt, _ := coverageDigestFixture(nil, []byte("body"))
	failure := errors.New("test read failure")
	exchange.Response = coverageFailingReader{failure}
	if _, reason, err := coverageEvidenceDigest(t.Context(), exchange, receipt); !errors.Is(err, failure) || reason != "" {
		t.Fatalf("read failure swallowed: reason=%q err=%v", reason, err)
	}
	exchange, receipt, _ = coverageDigestFixture(nil, []byte("body"))
	ctx, cancel := context.WithCancel(t.Context())
	reader := &coverageCancellingReader{cancel: cancel}
	exchange.Response = reader
	if _, reason, err := coverageEvidenceDigest(ctx, exchange, receipt); !errors.Is(err, context.Canceled) || reason != "" || reader.reads != 1 {
		t.Fatalf("cancelled body kept reading: reads=%d reason=%q err=%v", reader.reads, reason, err)
	}
}

// The baseline follows the previous ObserveCoverage byte construction exactly.
func legacyCoverageDigest(exchange traffic.EvidenceExchange) string {
	digest := sha256.New()
	io.WriteString(digest, exchange.URL+"\n"+exchange.ReqHead+"\n"+exchange.RespHead)
	var bodies [][]byte
	for _, body := range []struct {
		reader io.Reader
		size   int64
	}{{exchange.Request, exchange.ReqLen}, {exchange.Response, exchange.RespLen}} {
		bodyDigest := sha256.New()
		var captured bytes.Buffer
		io.Copy(io.MultiWriter(digest, bodyDigest, &captured), io.LimitReader(body.reader, body.size+1))
		bodies = append(bodies, captured.Bytes())
	}
	output := "=== REQUEST ===\n" + exchange.ReqHead + "\n" + string(bodies[0]) + "\n\n=== RESPONSE ===\n" + exchange.RespHead + "\n" + string(bodies[1])
	return fmt.Sprintf("%x", sha256.Sum256([]byte(output)))
}

func BenchmarkCoverageEvidenceDigest(b *testing.B) {
	for _, size := range []int{1 << 20, int(maxBodyBytes)} {
		body := bytes.Repeat([]byte("x"), size)
		exchange, receipt, _ := coverageDigestFixture(nil, body)
		for _, mode := range []string{"legacy", "stream"} {
			b.Run(fmt.Sprintf("%dMiB/%s", size>>20, mode), func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					exchange.Request, exchange.Response = bytes.NewReader(nil), bytes.NewReader(body)
					if mode == "legacy" {
						if legacyCoverageDigest(exchange) != receipt {
							b.Fatal("baseline receipt changed")
						}
					} else if _, reason, err := coverageEvidenceDigest(b.Context(), exchange, receipt); reason != "" || err != nil {
						b.Fatalf("reason=%q err=%v", reason, err)
					}
				}
			})
		}
	}
}
