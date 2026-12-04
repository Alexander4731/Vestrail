package report

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/Alexander4731/Vestrail/db"
)

// This is a recipient-facing allowlist: no database string is exported as
// an enum until its value has been recognized.
type FindingReview struct {
	Disposition     string `json:"manual_status"`
	State           string `json:"verification_state"`
	Assurance       string `json:"assurance"`
	EvidenceVersion *int64 `json:"evidence_version"`
	CheckedVersion  int64  `json:"verification_evidence_version"`
	Stale           bool   `json:"stale"`
}

var stateLabels = map[string]string{
	"candidate": "候选发现", "running": "验证中", "verified": "机器已验证（限定判据）",
	"not_reproduced": "未复现", "inconclusive": "无法判定", "legacy_unverified": "历史未验证", "unknown": "未知",
}
var assuranceLabels = map[string]string{
	"none": "无", "evidence_bound": "仅证据来源/完整性已核对", "semantic_verified": "已核对限定语义判据", "unknown": "未知",
}

func projectReview(status string, v *db.VerificationSummary, current *int64) FindingReview {
	if !db.ValidFindingStatus(status) {
		status = "unknown"
	}
	p := FindingReview{Disposition: status, State: "legacy_unverified", Assurance: "none", EvidenceVersion: current}
	if v != nil {
		p.CheckedVersion, p.Stale = v.EvidenceVersion, v.Stale
		if v.State != "" {
			p.State = v.State
			if _, ok := stateLabels[p.State]; !ok {
				p.State = "unknown"
			}
		}
		if v.Assurance != "" {
			p.Assurance = v.Assurance
			if _, ok := assuranceLabels[p.Assurance]; !ok {
				p.Assurance = "unknown"
			}
		}
	}
	return p
}

func findingReview(f *db.DBFinding) FindingReview {
	v := f.Verification()
	return projectReview(f.Status, &v, &f.EvidenceVersion)
}

func (p FindingReview) markdown() string {
	version := "未知"
	if p.EvidenceVersion != nil {
		version = strconv.FormatInt(*p.EvidenceVersion, 10)
	}
	state := stateLabels[p.State]
	if p.Stale {
		state = "验证已过期，需要重新验证（上次：" + state + "）"
	}
	return fmt.Sprintf("- 人工处置：%s；验证：%s；保障：%s；证据版本：%s；验证记录版本：%d；验证过期：%t\n",
		p.Disposition, state, assuranceLabels[p.Assurance], version, p.CheckedVersion, p.Stale)
}

// Only these fields may leave the internal report in a summary. Unknown
// enum values could contain arbitrary old/user-supplied text.
type SummaryRow struct {
	ID       int64  `json:"finding_id,string"`
	Severity string `json:"severity"`
	FindingReview
}

func SummaryRows(fs []*db.DBFinding) []SummaryRow {
	rows := make([]SummaryRow, 0, len(fs))
	for _, f := range fs {
		severity := strings.ToLower(f.Severity)
		if sevRank(severity) > 4 || severity != strings.TrimSpace(severity) {
			severity = "unknown"
		}
		rows = append(rows, SummaryRow{f.ID, severity, findingReview(f)})
	}
	return rows
}

func writeLiteralBlock(b *strings.Builder, text string) {
	longest, run := 2, 0
	for i := 0; i < len(text); i++ {
		if text[i] == '`' {
			run++
			longest = max(longest, run)
		} else {
			run = 0
		}
	}
	fence := strings.Repeat("`", longest+1)
	b.WriteString(fence + "\n")
	b.WriteString(text)
	if !strings.HasSuffix(text, "\n") {
		b.WriteByte('\n')
	}
	b.WriteString(fence + "\n\n")
}
