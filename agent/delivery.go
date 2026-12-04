package agent

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/Alexander4731/Vestrail/db"
	"github.com/Alexander4731/Vestrail/intercept"
	"github.com/Alexander4731/Vestrail/internal/rootio"
	"github.com/Alexander4731/Vestrail/kernel"
	"github.com/Autumn-27/norma/harness"
	"github.com/Autumn-27/norma/llm"
	actool "github.com/Autumn-27/norma/tool"
)

type runEvidenceKey struct{}

type runEvidenceContext struct {
	snapshot func() []kernel.EvidenceBatch
	seed     func([]kernel.EvidenceBatch)
}

func WithRunEvidence(ctx context.Context, snapshot func() []kernel.EvidenceBatch, seed func([]kernel.EvidenceBatch)) context.Context {
	return context.WithValue(ctx, runEvidenceKey{}, runEvidenceContext{snapshot: snapshot, seed: seed})
}

func runEvidence(ctx context.Context) []kernel.EvidenceBatch {
	if evidence, ok := ctx.Value(runEvidenceKey{}).(runEvidenceContext); ok && evidence.snapshot != nil {
		return evidence.snapshot()
	}
	return nil
}

func seedRunEvidence(ctx context.Context, batches []kernel.EvidenceBatch) {
	if evidence, ok := ctx.Value(runEvidenceKey{}).(runEvidenceContext); ok && evidence.seed != nil {
		evidence.seed(batches)
	}
}

func VerifyArtifact(ctx context.Context, dir string, ref kernel.ArtifactRef) (kernel.ArtifactRef, []kernel.EvidenceBatch, error) {
	if ref.PathType != "" && ref.PathType != "file" {
		return ref, nil, fmt.Errorf("交付产物必须为具体文件；目录仅可作为输入上下文")
	}
	if dir == "" {
		return ref, nil, fmt.Errorf("未配置产物工作目录")
	}
	path := ref.Path
	if !filepath.IsAbs(path) {
		if !filepath.IsLocal(path) {
			return ref, nil, fmt.Errorf("产物必须提供可定位的文件路径")
		}
		path = filepath.Join(dir, path)
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return ref, nil, err
	}
	rootDir, err := filepath.Abs(dir)
	if err != nil {
		return ref, nil, err
	}
	rel, err := filepath.Rel(rootDir, abs)
	if err != nil || !filepath.IsLocal(rel) {
		return ref, nil, fmt.Errorf("产物必须位于工作目录内: %s", path)
	}
	root, err := os.OpenRoot(rootDir)
	if err != nil {
		return ref, nil, err
	}
	defer root.Close()
	f, info, err := rootio.OpenFile(root, rel)
	if err != nil {
		return ref, nil, fmt.Errorf("产物不可读: %s: %w", path, err)
	}
	defer f.Close()
	if info.Size() == 0 || info.Size() > rootio.MaxFileBytes {
		return ref, nil, fmt.Errorf("产物大小必须在 1 字节到 2 MiB 之间: %s", path)
	}
	h := sha256.New()
	var preview bytes.Buffer
	reader := bufio.NewReaderSize(io.TeeReader(io.LimitReader(f, rootio.MaxFileBytes+1), h), 32*1024)
	const previewLimit = 256 << 10
	line := []byte{}
	lineTooLong, lineHasSchema := false, false
	batches := []kernel.EvidenceBatch{}
	var parseErr error
	var bytesRead int64
	for {
		if err := ctx.Err(); err != nil {
			return ref, nil, err
		}
		fragment, readErr := reader.ReadSlice('\n')
		bytesRead += int64(len(fragment))
		if remaining := previewLimit - preview.Len(); remaining > 0 {
			preview.Write(fragment[:min(remaining, len(fragment))])
		}
		if ref.Provenance != "source_code" {
			lineHasSchema = lineHasSchema || bytes.Contains(fragment, []byte(kernel.BatchSchemaV1))
			if len(line)+len(fragment) <= rootio.MaxFileBytes {
				line = append(line, fragment...)
			} else {
				lineTooLong = true
			}
		}
		if readErr == bufio.ErrBufferFull {
			continue
		}
		trimmed := bytes.TrimSpace(line)
		structured := json.Valid(trimmed) && bytes.HasPrefix(trimmed, []byte("{"))
		if ref.Provenance != "source_code" && (ref.Kind == "batch_log" && len(trimmed) > 0 || structured && lineHasSchema) {
			parsed := kernel.ExtractEvidenceBatches(string(line))
			if lineTooLong || len(parsed) != 1 {
				parseErr = fmt.Errorf("产物批次数据无法解析: %s", path)
			} else if batch := parsed[0]; kernel.ValidateBatch(batch) != nil || !batch.Valid || !batch.PreconditionOK {
				parseErr = fmt.Errorf("产物含无效批次: %s", path)
			} else if len(batches) == 0 || !kernel.MergeNegativeBatch(&batches[len(batches)-1], batch) {
				batches = append(batches, batch)
			}
		}
		line, lineTooLong, lineHasSchema = line[:0], false, false
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			return ref, nil, readErr
		}
	}
	if bytesRead != info.Size() {
		return ref, nil, fmt.Errorf("产物读取期间大小已变化: %s", path)
	}
	digest := hex.EncodeToString(h.Sum(nil))
	if ref.Digest != "" && ref.Digest != digest {
		return ref, nil, fmt.Errorf("产物内容已变化: %s", path)
	}
	if ref.Provenance != "source_code" {
		var whole kernel.EvidenceBatch
		if info.Size() <= int64(preview.Len()) && json.Unmarshal(preview.Bytes(), &whole) == nil && whole.Schema == kernel.BatchSchemaV1 {
			batches = []kernel.EvidenceBatch{whole}
		} else if info.Size() <= int64(preview.Len()) && json.Valid(preview.Bytes()) && bytes.HasPrefix(bytes.TrimSpace(preview.Bytes()), []byte("[")) {
			var items []kernel.EvidenceBatch
			if err := json.Unmarshal(preview.Bytes(), &items); err == nil {
				batches = nil
				for _, item := range items {
					if item.Schema == kernel.BatchSchemaV1 {
						batches = append(batches, item)
					}
				}
			} else if ref.Kind == "batch_log" {
				return ref, nil, err
			}
		} else if parseErr != nil {
			return ref, nil, parseErr
		}
		if ref.Kind == "batch_log" && len(batches) == 0 {
			return ref, nil, fmt.Errorf("产物缺少有效批次: %s", path)
		}
	}
	for _, batch := range batches {
		if err := kernel.ValidateBatch(batch); err != nil || !batch.Valid || !batch.PreconditionOK {
			return ref, nil, fmt.Errorf("产物含无效批次: %s", path)
		}
	}
	ref.Path, ref.Digest, ref.Size, ref.Valid = path, digest, info.Size(), true
	return ref, batches, nil
}

func ValidateScopeBatches(scope string, batches []kernel.EvidenceBatch) error {
	ranges := kernel.PortScopeRanges(scope)
	if len(ranges) == 0 {
		return nil
	}
	for _, b := range batches {
		if b.RangeStart == 0 && b.RangeEnd == 0 {
			continue
		}
		if !b.Valid || !b.PreconditionOK || b.UniqueCovered <= 0 {
			continue
		}
		contained := false
		for _, bounds := range ranges {
			if b.RangeStart >= int64(bounds[0]) && b.RangeEnd <= int64(bounds[1]) {
				contained = true
				break
			}
		}
		if !contained {
			return fmt.Errorf("批次范围 %d–%d 超出意图声明的端口范围", b.RangeStart, b.RangeEnd)
		}
	}
	return nil
}

func CompleteScopeCovered(scope string, batches []kernel.EvidenceBatch) bool {
	hasCoverage := false
	for _, batch := range batches {
		if kernel.ValidateBatch(batch) == nil && batch.Valid && batch.PreconditionOK && batch.UniqueCovered > 0 {
			hasCoverage = true
			break
		}
	}
	if !hasCoverage {
		return false
	}
	tracker := kernel.NewCoverageTracker(scope)
	tracker.Seed(batches)
	for _, bounds := range kernel.PortScopeRanges(scope) {
		if !tracker.CoversRange(int64(bounds[0]), int64(bounds[1])) {
			return false
		}
	}
	return true
}

func (t *ToolSet) noteEvidenceRead(ctx context.Context, ids []int64) {
	versions, err := t.ts.EvidenceVersions(ctx, ids)
	if err != nil {
		return
	}
	t.updateWrites(func(w *WriteCounts) {
		if w.ConsumedEvidenceVersions == nil {
			w.ConsumedEvidenceVersions = map[int64]int{}
		}
		for id, version := range versions {
			w.ConsumedEvidenceVersions[id] = version
		}
	})
}

const finishWorkExampleJSON = `{"delivery_status":"partial_checkpoint","summary":"已完成指纹与基础注入探测，剩余鉴权后接口待测","checkpoint":{"completed_scope":"/api/public/*","remaining_scope":"/api/admin/*","next_action":"获取有效会话后重放管理接口","valid_artifacts":[{"path":"cmd-output/probe.txt","provenance":"target_response"}]}}`

type finishWorkInput struct {
	CoverageResults []kernel.CoverageResult
	Status          kernel.DeliveryStatus
	Summary         string
	EvidenceIDs     []int64
	Checkpoint      *kernel.Checkpoint
}

func decodeFinishWorkRequest(raw json.RawMessage) (finishWorkInput, string) {
	var out finishWorkInput
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return out, "必须提供交付状态(delivery_status)和简短说明(summary)；示例: " + finishWorkExampleJSON
	}
	var top map[string]json.RawMessage
	if err := json.Unmarshal(trimmed, &top); err != nil || top == nil {
		return out, fmt.Sprintf("finish_work 参数必须是合法 JSON 对象 (%v)；示例: %s", err, finishWorkExampleJSON)
	}
	if data, ok := top["coverage_results"]; ok {
		if err := json.Unmarshal(data, &out.CoverageResults); err != nil {
			return out, "coverage_results 必须为逐项检查结果数组"
		}
		for _, result := range out.CoverageResults {
			if result.Observation != nil || result.RunID != "" {
				return out, "机器观察和运行身份由宿主提供"
			}
		}
	}
	if rawStatus, ok := top["delivery_status"]; ok && !isNullJSON(rawStatus) {
		var s string
		if err := json.Unmarshal(rawStatus, &s); err != nil {
			return out, fmt.Sprintf("delivery_status: 期望字符串 (complete | partial_checkpoint | precondition_blocked | handed_back)，收到 %s", previewJSONToken(rawStatus))
		}
		out.Status = kernel.DeliveryStatus(strings.TrimSpace(s))
	}
	if rawSummary, ok := top["summary"]; ok && !isNullJSON(rawSummary) {
		if err := json.Unmarshal(rawSummary, &out.Summary); err != nil {
			return out, fmt.Sprintf("summary: 期望字符串，收到 %s", previewJSONToken(rawSummary))
		}
	}
	if strings.TrimSpace(string(out.Status)) == "" || strings.TrimSpace(out.Summary) == "" {
		return out, "必须提供非空的 delivery_status 和 summary"
	}
	if rawEv, ok := top["evidence_ids"]; ok && !isNullJSON(rawEv) {
		var items []json.RawMessage
		if err := json.Unmarshal(rawEv, &items); err != nil {
			return out, fmt.Sprintf("evidence_ids: 期望整数数组(如 [12, 15])，收到 %s", previewJSONToken(rawEv))
		}
		out.EvidenceIDs = make([]int64, 0, len(items))
		for i, item := range items {
			id := pid(item)
			if id <= 0 {
				return out, fmt.Sprintf("evidence_ids[%d]: 期望正整数节点 ID，收到 %s", i, previewJSONToken(item))
			}
			out.EvidenceIDs = append(out.EvidenceIDs, id)
		}
	}
	if rawCP, ok := top["checkpoint"]; ok && !isNullJSON(rawCP) {
		var cpMap map[string]json.RawMessage
		if err := json.Unmarshal(rawCP, &cpMap); err != nil || cpMap == nil {
			return out, fmt.Sprintf("checkpoint: 期望 JSON 对象 {completed_scope, remaining_scope, next_action, valid_artifacts, invalid_artifacts}，收到 %s；示例: %s", previewJSONToken(rawCP), finishWorkExampleJSON)
		}
		cp := &kernel.Checkpoint{}
		for _, field := range []struct {
			name string
			dst  *string
		}{
			{"completed_scope", &cp.CompletedScope},
			{"remaining_scope", &cp.RemainingScope},
			{"next_action", &cp.NextAction},
		} {
			if rawVal, exists := cpMap[field.name]; exists && !isNullJSON(rawVal) {
				if err := json.Unmarshal(rawVal, field.dst); err != nil {
					return out, fmt.Sprintf("checkpoint.%s: 期望字符串，收到 %s（请将列表合并为一段简要字符串说明）", field.name, previewJSONToken(rawVal))
				}
			}
		}
		if rawValid, exists := cpMap["valid_artifacts"]; exists && !isNullJSON(rawValid) {
			var items []json.RawMessage
			if err := json.Unmarshal(rawValid, &items); err != nil {
				return out, fmt.Sprintf("checkpoint.valid_artifacts: 期望数组 [{\"path\":\"...\"}]，收到 %s；示例: %s", previewJSONToken(rawValid), finishWorkExampleJSON)
			}
			cp.ValidArtifacts = make([]kernel.ArtifactRef, 0, len(items))
			for i, item := range items {
				var pathStr string
				if err := json.Unmarshal(item, &pathStr); err == nil {
					pathStr = strings.TrimSpace(pathStr)
					if pathStr == "" {
						return out, fmt.Sprintf("checkpoint.valid_artifacts[%d]: 路径字符串不能为空", i)
					}
					cp.ValidArtifacts = append(cp.ValidArtifacts, kernel.ArtifactRef{Path: pathStr})
					continue
				}
				var ref kernel.ArtifactRef
				if err := json.Unmarshal(item, &ref); err != nil {
					return out, fmt.Sprintf("checkpoint.valid_artifacts[%d]: 期望对象 {\"path\":\"...\",\"provenance\":\"...\"}，解析失败 (%v)；示例: %s", i, err, finishWorkExampleJSON)
				}
				if strings.TrimSpace(ref.Path) == "" {
					return out, fmt.Sprintf("checkpoint.valid_artifacts[%d].path: 必填文件路径不能为空", i)
				}
				cp.ValidArtifacts = append(cp.ValidArtifacts, ref)
			}
		}
		if rawInvalid, exists := cpMap["invalid_artifacts"]; exists && !isNullJSON(rawInvalid) {
			if err := json.Unmarshal(rawInvalid, &cp.InvalidArtifacts); err != nil {
				return out, fmt.Sprintf("checkpoint.invalid_artifacts: 期望字符串路径数组 [\"...\"]，收到 %s", previewJSONToken(rawInvalid))
			}
		}
		out.Checkpoint = cp
	}
	return out, ""
}

func isNullJSON(raw json.RawMessage) bool {
	t := bytes.TrimSpace(raw)
	return len(t) == 0 || bytes.Equal(t, []byte("null"))
}

func previewJSONToken(raw json.RawMessage) string {
	s := strings.TrimSpace(string(raw))
	if len(s) > 80 {
		return s[:80] + "…"
	}
	return s
}

func finishWorkCheckpointSchema() map[string]any {
	return map[string]any{
		"type":        "object",
		"description": "结构化断点交接对象（所有子字段可选，但 partial_checkpoint / handed_back 建议填写已完成与剩余范围及下一步）",
		"properties": map[string]any{
			"completed_scope": str("本轮已实际完成验证的范围说明（单字符串）"),
			"remaining_scope": str("尚未完成、留待后续继续的范围说明（单字符串）"),
			"next_action":     str("建议下一轮直接执行的最小具体动作（单字符串）"),
			"valid_artifacts": map[string]any{
				"type":        "array",
				"description": "本轮产出的有效本地文件产物列表：推荐传含 path 的对象，解码层兼容旧版路径字符串",
				"items": map[string]any{
					"type": "object",
					"properties": map[string]any{
						"path":       str("产物文件路径（相对于工作目录或绝对路径，必填）"),
						"kind":       str("可选：产物类别，如 batch_log / script_output / capture"),
						"provenance": str("可选：来源类别，如 target_response / source_code / tool_output"),
						"digest":     str("可选：SHA256 摘要"),
					},
					"required": []string{"path"},
				},
			},
			"invalid_artifacts": map[string]any{
				"type":        "array",
				"items":       map[string]any{"type": "string"},
				"description": "本轮作废或损坏的产物路径列表",
			},
		},
	}
}

func (t *ToolSet) finishWork() actool.CoreTool {
	return t.writeRawExpTool("finish_work", "提交本意图的明确交付回执。完成用 complete；已有部分结果用 partial_checkpoint；前提不成立用 precondition_blocked；尚未完成交回用 handed_back。checkpoint 允许零新事实；引用有效证据、已登记资产或核验后的产物。", obj(map[string]any{
		"delivery_status": map[string]any{
			"type":        "string",
			"enum":        []string{"complete", "partial_checkpoint", "precondition_blocked", "handed_back"},
			"description": "交付状态：complete(完成并有证据/产物) | partial_checkpoint(阶段性断点) | precondition_blocked(前提不满足) | handed_back(未完成交回)",
		},
		"summary":      str("本次交付结论及未完成部分的简短说明"),
		"evidence_ids": map[string]any{"type": "array", "items": map[string]any{"type": "integer"}, "description": "支撑交付的 fact/finding 节点 ID 整数数组；省略时采用本次写回的证据"},
		"checkpoint":   finishWorkCheckpointSchema(),
		"coverage_results": map[string]any{"type": "array", "maxItems": db.MaxCoverageChecks, "items": obj(map[string]any{
			"check_id": intp("本次绑定的检查 ID"), "outcome": map[string]any{"type": "string", "enum": []string{"reported_no_issue", "finding", "blocked", "needs_review"}}, "reason": str("实际观察与原因"), "evidence_node_id": intp("本任务事实或发现 ID"), "receipt_id": intp("可选：traffic_get 的宿主执行回执 ID，支持 https-hsts-v1")}, "check_id", "outcome", "reason")},
	}, "delivery_status", "summary"), func(ctx context.Context, raw json.RawMessage) (actool.Result, error) {
		req, errMsg := decodeFinishWorkRequest(raw)
		if errMsg != "" {
			return actool.Errorf(errMsg), nil
		}
		switch req.Status {
		case kernel.DeliveryComplete, kernel.DeliveryPartialCheckpoint, kernel.DeliveryPreconditionBlocked, kernel.DeliveryHandedBack:
		default:
			return actool.Errorf(fmt.Sprintf("未知交付状态 %q，可选值: complete | partial_checkpoint | precondition_blocked | handed_back", req.Status)), nil
		}
		seenChecks := map[int64]bool{}
		for i := range req.CoverageResults {
			result := &req.CoverageResults[i]
			bound := false
			for _, id := range t.contract.CoverageCheckIDs {
				bound = bound || id == result.CheckID
			}
			if !bound || seenChecks[result.CheckID] || strings.TrimSpace(result.Reason) == "" || len(result.Reason) > 8192 || result.EvidenceNodeID < 0 || result.ReceiptID < 0 {
				return actool.Errorf("coverage_results 只能引用本次绑定的检查，并提供唯一检查 ID 与有效理由"), nil
			}
			switch result.Outcome {
			case "reported_no_issue", "finding", "blocked", "needs_review":
			default:
				return actool.Errorf("检查结果无效"), nil
			}
			if result.EvidenceNodeID > 0 {
				node, err := t.ts.GetNode(result.EvidenceNodeID)
				if err != nil || node == nil || (node.Kind != db.KindFact && node.Kind != db.KindFinding) {
					return actool.Errorf("检查证据必须属于本任务"), nil
				}
			}
			seenChecks[result.CheckID] = true
			result.RunID = intercept.RunIDFrom(ctx)
			if result.EvidenceNodeID > 0 && t.coverageVerifier != nil {
				observation, why, err := t.coverageVerifier.ObserveCoverage(ctx, t.taskID, t.workerIntentID, *result)
				if err != nil {
					return actool.Errorf("读取检查证据失败: " + err.Error()), nil
				}
				result.Observation = observation
				if why != "" {
					result.Reason += "；" + why
				}
			}
		}
		if req.Status == kernel.DeliveryComplete {
			missing := []int64{}
			for _, id := range t.contract.CoverageCheckIDs {
				if !seenChecks[id] {
					missing = append(missing, id)
				}
			}
			if len(missing) > 0 {
				return actool.Errorf(fmt.Sprintf("complete 尚缺 %d 项绑定检查结果（检查 ID: %v）；请逐项记录观察或阻塞，未完成时提交 partial_checkpoint / handed_back", len(missing), missing[:min(len(missing), 20)])), nil
			}
		}
		written := t.Writes()
		if req.Checkpoint == nil {
			req.Checkpoint = written.Checkpoint
		}
		if len(req.EvidenceIDs) == 0 {
			req.EvidenceIDs = written.EvidenceIDs
		}
		for _, id := range req.EvidenceIDs {
			node, err := t.ts.GetNodeWithSources(id)
			if err != nil || node == nil || (node.Kind != db.KindFact && node.Kind != db.KindFinding) || node.State != "confirmed" {
				return actool.Errorf("evidence_ids 必须引用可用的事实或发现"), nil
			}
		}
		t.noteEvidenceRead(ctx, req.EvidenceIDs)
		batches := runEvidence(ctx)
		artifacts := 0
		if req.Checkpoint != nil {
			refs := req.Checkpoint.ValidArtifacts
			req.Checkpoint.ValidArtifacts = nil
			for _, ref := range refs {
				verified, batch, err := VerifyArtifact(ctx, t.artifactDir, ref)
				if err != nil {
					if req.Status == kernel.DeliveryComplete {
						return actool.Errorf(err.Error()), nil
					}
					req.Checkpoint.InvalidArtifacts = append(req.Checkpoint.InvalidArtifacts, ref.Path)
					continue
				}
				if err := ValidateScopeBatches(t.contract.Scope, batch); err != nil {
					return actool.Errorf(err.Error()), nil
				}
				req.Checkpoint.ValidArtifacts = append(req.Checkpoint.ValidArtifacts, verified)
				batches = append(batches, batch...)
				known := false
				for _, input := range t.contract.Inputs {
					known = known || (input.Digest != "" && input.Digest == verified.Digest)
				}
				if !known {
					artifacts++
				}
			}
		}
		acceptedArtifacts := 0
		if req.Checkpoint != nil {
			acceptedArtifacts = len(req.Checkpoint.ValidArtifacts)
		}
		hasRangeBatch := false
		for _, batch := range batches {
			if batch.RangeStart > 0 || batch.RangeEnd > 0 {
				hasRangeBatch = true
				break
			}
		}
		requiresBatchCoverage := hasRangeBatch || strings.Contains(strings.ToLower(t.contract.Deliverable), kernel.BatchSchemaV1)
		if req.Status == kernel.DeliveryComplete && (len(req.EvidenceIDs) == 0 && acceptedArtifacts == 0 && written.Assets == 0 || requiresBatchCoverage && !CompleteScopeCovered(t.contract.Scope, batches)) {
			return actool.Errorf("最小交付尚缺证据、有效产物或完整覆盖，请提交 partial_checkpoint / handed_back"), nil
		}
		if ctx.Err() != nil {
			return actool.Errorf("交付已超过执行预算，请保留现有证据后重试"), nil
		}
		t.updateWrites(func(w *WriteCounts) {
			w.CoverageResults = append([]kernel.CoverageResult(nil), req.CoverageResults...)
			w.DeliveryStatus = req.Status
			if req.Checkpoint != nil {
				w.Checkpoint = req.Checkpoint
			}
			seen := map[int64]bool{}
			for _, id := range w.EvidenceIDs {
				seen[id] = true
			}
			for _, id := range req.EvidenceIDs {
				if !seen[id] {
					w.EvidenceIDs = append(w.EvidenceIDs, id)
					seen[id] = true
				}
			}
			w.DeliveryFinalized, w.FinalText = true, req.Summary
			w.ValidBatches = append([]kernel.EvidenceBatch(nil), batches...)
			w.ResearchGain.Artifacts = max(w.ResearchGain.Artifacts, artifacts)
		})
		latest := t.Writes()
		finalGain := latest.ResearchGain
		finalGain.Assets = latest.Assets
		harness.RequestCompletion(ctx, req.Summary)
		return jsonResult(map[string]any{"delivery_status": req.Status, "checkpoint": latest.Checkpoint, "research_gain": finalGain})
	})
}

type workerDeliveryHooks struct {
	harness.HookRunner
	tools     *ToolSet
	requested bool
}

func (h *workerDeliveryHooks) PreToolUse(ctx context.Context, name string, input []byte) (bool, string, []byte) {
	if h.tools.Writes().DeliveryFinalized {
		return true, "本意图已提交明确交付回执", nil
	}
	if h.HookRunner != nil {
		return h.HookRunner.PreToolUse(ctx, name, input)
	}
	return false, "", nil
}

func (h *workerDeliveryHooks) PostToolUse(ctx context.Context, name string, input, result []byte, isErr bool) {
	if h.HookRunner != nil {
		h.HookRunner.PostToolUse(ctx, name, input, result, isErr)
	}
}

func (h *workerDeliveryHooks) Stop(ctx context.Context, messages []llm.Message) (bool, []string, string) {
	if h.HookRunner != nil {
		if stop, blockers, message := h.HookRunner.Stop(ctx, messages); stop || len(blockers) > 0 || message != "" {
			return stop, blockers, message
		}
	}
	if !h.requested && !h.tools.Writes().DeliveryFinalized {
		h.requested = true
		return false, []string{"请现在调用 finish_work 提交明确交付回执；未完成时提交剩余范围与下一步，允许零新事实。"}, ""
	}
	return false, nil, ""
}
