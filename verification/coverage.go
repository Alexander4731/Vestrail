package verification

import (
	"bufio"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/Alexander4731/Vestrail/db"
	"github.com/Alexander4731/Vestrail/kernel"
	"github.com/Alexander4731/Vestrail/traffic"
)

// ObserveCoverage only interprets captured evidence. It never dispatches a probe.
func (s Service) ObserveCoverage(ctx context.Context, taskID, intentID int64, result kernel.CoverageResult) (*kernel.CoverageObservation, string, error) {
	if s.Store == nil || s.Store.Traffic == nil {
		return nil, "流量证据存储不可用", nil
	}
	var spec db.CoverageCheckSpec
	err := s.Store.DB.QueryRowContext(ctx, `SELECT c.target_ref,c.principal_ref,c.test_id,c.precondition_version FROM coverage_checks c JOIN coverage_plans p ON p.id=c.plan_id WHERE c.id=$1 AND p.task_id=$2`, result.CheckID, taskID).Scan(&spec.TargetRef, &spec.PrincipalRef, &spec.TestID, &spec.PreconditionVersion)
	if err != nil {
		return nil, "", err
	}
	if spec.TestID != "https-hsts-v1" || spec.PreconditionVersion != 1 {
		return nil, "该检查暂无确定性判据，保留自报结果", nil
	}
	if result.EvidenceNodeID <= 0 {
		return nil, "需要本任务事实节点承载观察", nil
	}
	if result.ReceiptID == 0 {
		err = s.Store.DB.QueryRowContext(ctx, `SELECT approval_id FROM tool_execution_receipts WHERE task_id=$1 AND intent_id=$2 AND run_id=$3 AND tool_name='traffic_get' ORDER BY approval_id DESC LIMIT 1`, fmt.Sprint(taskID), intentID, result.RunID).Scan(&result.ReceiptID)
		if err == sql.ErrNoRows {
			return nil, "本次运行暂无可信 traffic_get 回执，保留自报", nil
		}
		if err != nil {
			return nil, "", err
		}
	}
	var receipt *db.VerificationReceipt
	var input json.RawMessage
	err = s.Store.DB.WithEvidenceTx(ctx, func(tx *sql.Tx) error {
		var e error
		receipt, input, e = db.CoverageExecutionReceiptTx(ctx, tx, taskID, intentID, result.RunID, result.ReceiptID)
		return e
	})
	if err == sql.ErrNoRows {
		return nil, "未找到本次运行的 traffic_get 执行回执", nil
	}
	if err != nil {
		return nil, "", err
	}
	if receipt.State != "succeeded" || !receipt.Complete {
		return nil, "执行回执未完成或输出被截断", nil
	}
	var args struct {
		ID string `json:"id"`
	}
	if json.Unmarshal(input, &args) != nil || args.ID == "" {
		return nil, "回执缺少流量 ID", nil
	}
	var observation *kernel.CoverageObservation
	var reason string
	err = s.Store.Traffic.ReadEvidence(ctx, []string{args.ID}, func(exchange traffic.EvidenceExchange) error {
		outcome, why := observeHSTS(spec, exchange)
		if outcome == "" {
			reason = why
			return nil
		}
		digest, unavailable, err := coverageEvidenceDigest(ctx, exchange, receipt.OutputSHA256)
		if err != nil {
			return err
		}
		if unavailable != "" {
			reason = unavailable
			return nil
		}
		observation = &kernel.CoverageObservation{ReceiptID: receipt.ID, ReceiptVersion: receipt.Version, Verifier: "https-hsts", Version: db.CurrentHSTSVerifierVersion, Outcome: outcome, Reason: why, EvidenceSHA256: digest, Target: spec.TargetRef, Principal: spec.PrincipalRef, RequestHead: exchange.ReqHead, ResponseHead: exchange.RespHead}
		return ctx.Err()
	})
	if err != nil {
		return nil, "", err
	}
	return observation, reason, nil
}

// Hash the exact traffic_get receipt format without retaining complete bodies.
// The evidence digest retains its existing byte order independently of the
// receipt digest. Length, full body digest and full receipt checks all remain.
func coverageEvidenceDigest(ctx context.Context, exchange traffic.EvidenceExchange, receiptSHA256 string) (string, string, error) {
	evidenceDigest := sha256.New()
	io.WriteString(evidenceDigest, exchange.URL+"\n"+exchange.ReqHead+"\n"+exchange.RespHead)
	receiptDigest := sha256.New()
	for _, body := range []struct {
		prefix string
		reader io.Reader
		size   int64
		digest string
	}{
		{"=== REQUEST ===\n" + exchange.ReqHead + "\n", exchange.Request, exchange.ReqLen, exchange.ReqHash},
		{"\n\n=== RESPONSE ===\n" + exchange.RespHead + "\n", exchange.Response, exchange.RespLen, exchange.RespHash},
	} {
		if body.size < 0 || body.size > maxBodyBytes {
			return "", "响应证据超过校验上限", nil
		}
		io.WriteString(receiptDigest, body.prefix)
		bodyDigest := sha256.New()
		reader := coverageContextReader{ctx: ctx, reader: body.reader}
		n, err := io.Copy(io.MultiWriter(evidenceDigest, bodyDigest, receiptDigest), io.LimitReader(reader, body.size+1))
		if err != nil {
			return "", "", err
		}
		if n != body.size || body.digest != "" && fmt.Sprintf("%x", bodyDigest.Sum(nil)) != body.digest {
			return "", "流量正文不完整或摘要变化", nil
		}
	}
	if err := ctx.Err(); err != nil {
		return "", "", err
	}
	if fmt.Sprintf("%x", receiptDigest.Sum(nil)) != receiptSHA256 {
		return "", "保存流量与执行回执输出不一致，需审阅", nil
	}
	return fmt.Sprintf("%x", evidenceDigest.Sum(nil)), "", nil
}

type coverageContextReader struct {
	ctx    context.Context
	reader io.Reader
}

func (r coverageContextReader) Read(body []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.reader.Read(body)
}

func observeHSTS(spec db.CoverageCheckSpec, e traffic.EvidenceExchange) (string, string) {
	target, err := url.Parse(spec.TargetRef)
	if err != nil || target.Scheme != "https" || target.Host == "" || target.User != nil || target.RawQuery != "" || target.Fragment != "" || target.Path != "" && target.Path != "/" {
		return "", "HSTS 检查需明确 HTTPS origin"
	}
	actual, err := url.Parse(e.URL)
	if err != nil || actual.Scheme != "https" || !strings.EqualFold(actual.Host, target.Host) || actual.User != nil {
		return "", "响应目标与检查不匹配"
	}
	if spec.PrincipalRef != "anonymous" {
		return "", "首版仅支持无凭据的 anonymous 身份"
	}
	if len(e.ReqHead) > 64<<10 || len(e.RespHead) > 64<<10 {
		return "", "报文头超出校验上限"
	}
	req, err := http.ReadRequest(bufio.NewReader(strings.NewReader(strings.ReplaceAll(e.ReqHead, "\r\n", "\n") + "\n\n")))
	if err != nil {
		return "", "请求头无法解析"
	}
	if req.Method != "GET" && req.Method != "HEAD" || req.URL.RawQuery != "" {
		return "", "首版只验证无查询参数的 GET/HEAD 响应"
	}
	if e.ReqLen != 0 || req.ContentLength > 0 || len(req.TransferEncoding) != 0 {
		return "", "请求包含正文或传输编码，不能认定为首版无凭据的 anonymous 请求"
	}
	if !strings.EqualFold(req.Host, actual.Host) {
		return "", "请求 Host 与响应来源不匹配"
	}
	for name := range req.Header {
		switch name {
		case "Accept", "Accept-Encoding", "Accept-Language", "User-Agent", "Connection", "Cache-Control", "Pragma", "Content-Length":
		default:
			return "", "请求包含未核实的身份或扩展头，不能认定 anonymous"
		}
	}
	responseHead := strings.ReplaceAll(e.RespHead, "\r\n", "\n")
	// The recording proxy persists its own abbreviated status line, "HTTP 200".
	if first, rest, ok := strings.Cut(responseHead, "\n"); ok && first == fmt.Sprintf("HTTP %d", e.Status) {
		responseHead = fmt.Sprintf("HTTP/1.1 %d %s\n%s", e.Status, http.StatusText(e.Status), rest)
	}
	resp, err := http.ReadResponse(bufio.NewReader(strings.NewReader(responseHead+"\n\n")), req)
	if err != nil || resp.StatusCode < 200 || resp.StatusCode != e.Status {
		return "", "响应状态无法核对"
	}
	values := resp.Header.Values("Strict-Transport-Security")
	if len(values) == 0 {
		return "finding", "本次 HTTPS 响应未提供 HSTS 头"
	}
	if len(values) != 1 {
		return "", "响应包含多个 HSTS 头，需审阅"
	}
	seen := map[string]bool{}
	var age uint64
	hasAge := false
	for _, directive := range strings.Split(values[0], ";") {
		pair := strings.SplitN(strings.TrimSpace(directive), "=", 2)
		name := strings.ToLower(pair[0])
		if name == "" || seen[name] {
			return "", "HSTS 指令为空或重复，需审阅"
		}
		seen[name] = true
		switch name {
		case "max-age":
			if len(pair) != 2 {
				return "", "HSTS max-age 缺少值"
			}
			value := strings.TrimSpace(pair[1])
			if strings.HasPrefix(value, "\"") || strings.HasSuffix(value, "\"") {
				if len(value) < 2 || !strings.HasPrefix(value, "\"") || !strings.HasSuffix(value, "\"") {
					return "", "HSTS max-age 引号无效"
				}
				value = value[1 : len(value)-1]
			}
			if value == "" || strings.IndexFunc(value, func(r rune) bool { return r < '0' || r > '9' }) >= 0 {
				return "", "HSTS max-age 无效"
			}
			age, err = strconv.ParseUint(value, 10, 64)
			if err != nil {
				return "", "HSTS max-age 超出范围"
			}
			hasAge = true
		case "includesubdomains", "preload":
			if len(pair) != 1 {
				return "", "HSTS 标记语法无效"
			}
		default:
			return "", "HSTS 含未支持的指令，需审阅"
		}
	}
	if !hasAge {
		return "", "HSTS 缺少 max-age，需审阅"
	}
	if age == 0 {
		return "finding", "本次 HTTPS 响应的 HSTS max-age=0"
	}
	return "reported_no_issue", "本次 HTTPS 响应有唯一有效的 HSTS 头，max-age>0；结论仅针对本响应"
}
