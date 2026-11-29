package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"regexp"
	"strings"
	"time"

	actool "github.com/Autumn-27/norma/tool"
)

var reVolatileTokens = regexp.MustCompile(`(?i)\b(?:[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}|20[2-9][0-9]-[01][0-9]-[0-3][0-9][t\s][0-2][0-9]:[0-5][0-9]:[0-5][0-9](?:\.[0-9]+)?z?)\b`)

func normalizeDynamicNoise(s string) []string {
	masked := reVolatileTokens.ReplaceAllString(s, "<DYN>")
	fields := strings.Fields(masked)
	if len(fields) > 2000 {
		fields = fields[:2000]
	}
	return fields
}

func tokenSequenceSimilarity(a, b string) float64 {
	ta := normalizeDynamicNoise(a)
	tb := normalizeDynamicNoise(b)
	if len(ta) == 0 && len(tb) == 0 {
		return 1.0
	}
	if len(ta) == 0 || len(tb) == 0 {
		return 0.0
	}
	freqA := make(map[string]int, len(ta))
	for _, tok := range ta {
		freqA[tok]++
	}
	common := 0
	for _, tok := range tb {
		if freqA[tok] > 0 {
			common++
			freqA[tok]--
		}
	}
	return (2.0 * float64(common)) / float64(len(ta)+len(tb))
}

// linearRegressionR2 computes ordinary least squares slope (ms per unit x) and R^2.
func linearRegressionR2(xs, ys []float64) (slope float64, r2 float64) {
	n := len(xs)
	if n < 2 || len(ys) != n {
		return 0, 0
	}
	var sumX, sumY float64
	for i := 0; i < n; i++ {
		sumX += xs[i]
		sumY += ys[i]
	}
	meanX := sumX / float64(n)
	meanY := sumY / float64(n)
	var num, denX, ssTot float64
	for i := 0; i < n; i++ {
		dx := xs[i] - meanX
		dy := ys[i] - meanY
		num += dx * dy
		denX += dx * dx
		ssTot += dy * dy
	}
	if denX == 0 || ssTot == 0 {
		return 0, 0
	}
	slope = num / denX
	intercept := meanY - slope*meanX
	var ssRes float64
	for i := 0; i < n; i++ {
		pred := slope*xs[i] + intercept
		diff := ys[i] - pred
		ssRes += diff * diff
	}
	r2 = max(0, 1.0-(ssRes/ssTot))
	if math.IsNaN(r2) {
		r2 = 0
	}
	return slope, r2
}

func (t *ToolSet) httpDiffVerifyTool(proxyAddrFn func() string) actool.CoreTool {
	return writeTool("http_diff_verify",
		"重复 HTTP 差分核验：boolean_pair 使用平衡顺序重复对照；time_ladder 使用三轮阶梯与每轮前后基线。返回可复核的启发式线索，不代表统计显著性或已确认漏洞。",
		obj(map[string]any{
			"mode":         str("核验模式：boolean_pair（真假对照差分）或 time_ladder（时间阶梯线性回归）"),
			"method":       str("HTTP 方法（默认 GET）"),
			"headers":      map[string]any{"type": "object", "description": "可选附加请求头"},
			"url_a":        str("boolean_pair 模式的条件 A（如真条件/基准）完整 URL"),
			"body_a":       str("boolean_pair 模式的条件 A 可选请求体"),
			"url_b":        str("boolean_pair 模式的条件 B（如假条件/对照）完整 URL"),
			"body_b":       str("boolean_pair 模式的条件 B 可选请求体"),
			"ladder_steps": map[string]any{"type": "array", "description": "time_ladder 模式的阶梯数组（至少 3 组，如 expected_sec=0, 1, 3），每项含 expected_sec、url、可选 body", "items": obj(map[string]any{"expected_sec": map[string]any{"type": "number"}, "url": str("该阶梯请求 URL"), "body": str("可选请求体")}, "expected_sec", "url")},
		}, "mode"),
		func(ctx context.Context, raw json.RawMessage) (actool.Result, error) {
			var in struct {
				Mode        string            `json:"mode"`
				Method      string            `json:"method"`
				Headers     map[string]string `json:"headers"`
				URLA        string            `json:"url_a"`
				BodyA       string            `json:"body_a"`
				URLB        string            `json:"url_b"`
				BodyB       string            `json:"body_b"`
				LadderSteps []struct {
					ExpectedSec float64 `json:"expected_sec"`
					URL         string  `json:"url"`
					Body        string  `json:"body"`
				} `json:"ladder_steps"`
			}
			if err := json.Unmarshal(raw, &in); err != nil {
				return actool.Errorf("参数解析失败: " + err.Error()), nil
			}
			method := strings.ToUpper(strings.TrimSpace(in.Method))
			if method == "" {
				method = http.MethodGet
			}
			proxyAddr := ""
			if proxyAddrFn != nil {
				proxyAddr = proxyAddrFn()
			}
			client, err := t.newDiagHTTPClient(proxyAddr, 20*time.Second)
			if err != nil {
				return actool.Errorf(err.Error()), nil
			}
			defer client.CloseIdleConnections()

			sendOnce := func(targetURL, body string) (int, string, float64, error) {
				req, err := http.NewRequestWithContext(ctx, method, targetURL, strings.NewReader(body))
				if err != nil {
					return 0, "", 0, err
				}
				for k, v := range in.Headers {
					req.Header.Set(k, v)
				}
				t0 := time.Now()
				resp, err := client.Do(req)
				elapsedMs := float64(time.Since(t0).Milliseconds())
				if err != nil {
					return 0, "", elapsedMs, err
				}
				defer resp.Body.Close()
				b, err := io.ReadAll(io.LimitReader(resp.Body, 64*1024+1))
				if err != nil {
					return 0, "", elapsedMs, err
				}
				if len(b) > 64*1024 {
					return 0, "", elapsedMs, fmt.Errorf("响应体超过 64 KiB，无法完整比较")
				}
				return resp.StatusCode, string(b), elapsedMs, nil
			}

			switch strings.TrimSpace(in.Mode) {
			case "boolean_pair":
				if strings.TrimSpace(in.URLA) == "" || strings.TrimSpace(in.URLB) == "" {
					return actool.Errorf("boolean_pair 模式必须同时提供 url_a 与 url_b"), nil
				}
				if err := t.checkTargetURLAllowed(ctx, in.URLA); err != nil {
					return actool.Errorf(err.Error()), nil
				}
				if err := t.checkTargetURLAllowed(ctx, in.URLB); err != nil {
					return actool.Errorf(err.Error()), nil
				}
				// ABBA / BAAB balances request order and breaks alternating server noise.
				statuses := [2][]int{}
				bodies := [2][]string{}
				for _, condition := range []int{0, 1, 1, 0, 1, 0, 0, 1} {
					target, body := in.URLA, in.BodyA
					if condition == 1 {
						target, body = in.URLB, in.BodyB
					}
					status, response, _, err := sendOnce(target, body)
					if err != nil {
						return actool.Errorf("对照请求失败: " + err.Error()), nil
					}
					statuses[condition] = append(statuses[condition], status)
					bodies[condition] = append(bodies[condition], response)
				}
				self := [2]float64{1, 1}
				stable := true
				for condition := range 2 {
					for i := range bodies[condition] {
						stable = stable && statuses[condition][i] == statuses[condition][0]
						for j := 0; j < i; j++ {
							self[condition] = min(self[condition], tokenSequenceSimilarity(bodies[condition][i], bodies[condition][j]))
						}
					}
					stable = stable && self[condition] >= .92
				}
				cross := 0.0
				for _, a := range bodies[0] {
					for _, b := range bodies[1] {
						cross = max(cross, tokenSequenceSimilarity(a, b))
					}
				}
				distinct := stable && (statuses[0][0] != statuses[1][0] || cross+.08 < min(self[0], self[1]))
				return jsonResult(map[string]any{
					"mode": "boolean_pair", "status_a": statuses[0], "status_b": statuses[1],
					"self_similarity_a": self[0], "self_similarity_b": self[1], "cross_similarity_ab": cross,
					"baseline_noise_stable": stable, "repeatable_difference": distinct,
					"statistical_significance": "not_tested", "verification_status": "candidate",
				})
			case "time_ladder":
				if len(in.LadderSteps) < 3 || len(in.LadderSteps) > 6 {
					return actool.Errorf("time_ladder 需要 3–6 个不同阶梯，包含 expected_sec=0 基线"), nil
				}
				baseline := -1
				seen := map[float64]bool{}
				for i, step := range in.LadderSteps {
					if step.ExpectedSec < 0 || step.ExpectedSec > 15 || seen[step.ExpectedSec] || strings.TrimSpace(step.URL) == "" {
						return actool.Errorf("阶梯必须有完整 URL，expected_sec 为 0–15 的不同数值"), nil
					}
					if err := t.checkTargetURLAllowed(ctx, step.URL); err != nil {
						return actool.Errorf(err.Error()), nil
					}
					seen[step.ExpectedSec] = true
					if step.ExpectedSec == 0 {
						baseline = i
					}
				}
				if baseline < 0 {
					return actool.Errorf("缺少 expected_sec=0 的基线请求"), nil
				}
				base := in.LadderSteps[baseline]
				var xs, ys []float64
				var samples []map[string]any
				var baselines []map[string]any
				comparable := true
				for round := range 3 {
					before, _, beforeMs, err := sendOnce(base.URL, base.Body)
					if err != nil {
						return actool.Errorf("前置基线失败: " + err.Error()), nil
					}
					roundTimes := make([]float64, len(in.LadderSteps))
					order := make([]int, len(in.LadderSteps))
					for position := range order {
						index := (position + round) % len(in.LadderSteps)
						order[position] = index
						step := in.LadderSteps[index]
						status, _, ms, err := sendOnce(step.URL, step.Body)
						if err != nil {
							return actool.Errorf("阶梯请求失败: " + err.Error()), nil
						}
						comparable = comparable && status == before && status >= 200 && status < 400
						roundTimes[position] = ms
						samples = append(samples, map[string]any{"round": round + 1, "position": position + 1,
							"expected_sec": step.ExpectedSec, "status": status, "elapsed_ms": ms})
					}
					after, _, afterMs, err := sendOnce(base.URL, base.Body)
					if err != nil {
						return actool.Errorf("后置基线失败: " + err.Error()), nil
					}
					comparable = comparable && after == before
					baselines = append(baselines, map[string]any{"round": round + 1, "before_ms": beforeMs, "after_ms": afterMs})
					for position, index := range order {
						fraction := float64(position+1) / float64(len(order)+1)
						localBaseline := beforeMs + (afterMs-beforeMs)*fraction
						xs = append(xs, in.LadderSteps[index].ExpectedSec)
						ys = append(ys, roundTimes[position]-localBaseline)
					}
				}
				slope, r2 := linearRegressionR2(xs, ys)
				return jsonResult(map[string]any{
					"mode": "time_ladder", "samples": samples, "baselines": baselines,
					"slope_ms_per_sec": slope, "r_squared": r2,
					"repeatable_delay_signal":  comparable && slope >= 700 && slope <= 1500 && r2 >= .94,
					"statistical_significance": "not_tested", "verification_status": "candidate",
					"note": "三轮交错阶梯，按前后基线校正漂移；R² 只描述拟合程度。需结合可控输入、服务端行为与独立复测确认，不能单凭阈值报告漏洞。",
				})
			default:
				return actool.Errorf("mode 仅支持 boolean_pair 或 time_ladder"), nil
			}
		})
}
