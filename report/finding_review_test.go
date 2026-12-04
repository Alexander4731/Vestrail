package report

import (
	"encoding/csv"
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/Alexander4731/Vestrail/db"
)

func TestFindingReviewAcrossExports(t *testing.T) {
	for _, tc := range []struct {
		state, assurance string
		stale            bool
		label            string
	}{
		{"verified", "semantic_verified", true, "验证已过期"},
		{"inconclusive", "none", false, "无法判定"},
		{"candidate", "evidence_bound", false, "仅证据来源/完整性已核对"},
		{"", "", false, "历史未验证"},
		{"unexpected", "unexpected", false, "未知"},
	} {
		t.Run(tc.state+tc.assurance, func(t *testing.T) {
			f := &db.DBFinding{Status: "confirmed", EvidenceVersion: 2, VerificationEvidenceVersion: 2, VerificationState: tc.state, VerificationAssurance: tc.assurance}
			if tc.stale {
				id := int64(1)
				f.VerificationAttemptID = &id
				f.VerificationEvidenceVersion--
			}
			v := f.Verification()
			n := &db.Node{FindingStatus: f.Status, FindingVerification: &v, FindingEvidenceVersion: &f.EvidenceVersion}
			row := findingReview(f)
			fs := []*db.DBFinding{f}
			for _, doc := range []string{Markdown(Input{Findings: []*db.Node{n}}), FindingsMarkdown(fs, time.Time{}), SingleFindingMarkdown(f, time.Time{})} {
				if !strings.Contains(doc, row.markdown()) || !strings.Contains(doc, tc.label) || !strings.Contains(doc, "人工处置：confirmed") || !strings.Contains(doc, "证据版本：2") {
					t.Fatal(doc)
				}
			}
			read := func(data []byte) [][]string {
				t.Helper()
				rows, err := csv.NewReader(strings.NewReader(strings.TrimPrefix(string(data), "\uFEFF"))).ReadAll()
				if err != nil {
					t.Fatal(err)
				}
				return rows
			}
			old, current := read(FindingsCSV(fs)), read(FindingsCSVv2(fs, false))
			if len(old[0]) != 10 || len(current[0]) != 15 || !reflect.DeepEqual(current[0][:10], old[0]) || !reflect.DeepEqual(current[1][:10], old[1]) || current[1][10] != row.State || current[1][11] != row.Assurance || current[1][12] != "2" || (current[1][14] == "true") != tc.stale {
				t.Fatal(old, current)
			}
		})
	}
}

func TestFindingSummaryUnrecognizedEnumIsNotFreeText(t *testing.T) {
	const canary = "confidential-canary"
	f := &db.DBFinding{Severity: canary, Status: canary, VerificationState: canary, VerificationAssurance: canary, Name: canary, Summary: canary, Evidence: canary, Report: canary, TaskDescription: canary}
	raw, err := json.Marshal(SummaryRows([]*db.DBFinding{f}))
	if err != nil || strings.Contains(string(raw), canary) || strings.Count(string(raw), "\"unknown\"") != 4 {
		t.Fatal(string(raw), err)
	}
}

func TestFindingLiteralFencePreservesEvidence(t *testing.T) {
	for _, tc := range []struct{ value, fence string }{
		{"plain\nline", "```"},
		{"  code\n```\n# internal\n```\n  tail  ", "````"},
		{"\n" + strings.Repeat("`", 40) + "\n\n", strings.Repeat("`", 41)},
		{"", ""},
	} {
		f := &db.DBFinding{Evidence: tc.value}
		payload, _ := json.Marshal(map[string]any{"evidence": map[string]string{"poc": tc.value}})
		for _, doc := range []string{Markdown(Input{Findings: []*db.Node{{Payload: payload}}}), SingleFindingMarkdown(f, time.Time{}), FindingsMarkdown([]*db.DBFinding{f}, time.Time{})} {
			if tc.value == "" {
				if strings.Contains(doc, "```") {
					t.Fatal(doc)
				}
				continue
			}
			want := tc.fence + "\n" + tc.value
			if !strings.HasSuffix(want, "\n") {
				want += "\n"
			}
			if !strings.Contains(doc, want+tc.fence+"\n") {
				t.Fatal(doc)
			}
		}
	}
}
