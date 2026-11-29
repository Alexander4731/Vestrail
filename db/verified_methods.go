package db

import (
	"context"
	"strings"
	"unicode"
)

// VerifiedMethod is a reference to an existing proof, not another copy of the
// finding or an assertion that its result transfers to a new target.
type VerifiedMethod struct {
	FindingID       int64  `json:"finding_id"`
	TaskID          int64  `json:"source_task_id"`
	AttemptID       int64  `json:"verification_attempt_id"`
	EvidenceVersion int64  `json:"evidence_version"`
	Category        string `json:"category"`
	Summary         string `json:"summary"`
	Verifier        string `json:"verifier"`
}

func (s *ExplorationStore) VerifiedMethods(ctx context.Context, categories ...string) ([]VerifiedMethod, error) {
	var classes []string
	for _, category := range categories {
		normalized := strings.Map(func(r rune) rune {
			if unicode.IsSpace(r) || r == '_' || r == '-' {
				return -1
			}
			return unicode.ToLower(r)
		}, category)
		if normalized != "" {
			classes = append(classes, normalized)
		}
	}
	rows, err := s.db.QueryContext(ctx, `SELECT f.id,f.task_id,va.id,f.evidence_version,f.vulnclass,left(f.summary,800),va.verifier
 FROM findings f JOIN finding_verification_attempts va ON va.id=f.verification_attempt_id AND va.finding_id=f.id
 JOIN tasks owner ON owner.exploration_id=$1 AND owner.deleted_at IS NULL
 JOIN tasks source ON source.id=f.task_id AND source.deleted_at IS NULL
 WHERE (f.task_id=owner.id OR EXISTS(SELECT 1 FROM task_relations r WHERE r.task_id=owner.id AND r.source_task_id=f.task_id))
 AND f.verification_state='verified' AND f.verification_assurance='semantic_verified'
 AND va.state='completed' AND va.outcome='supported' AND va.assurance='semantic_verified'
 AND va.evidence_version=f.evidence_version AND NOT `+verificationStaleSQL+`
 AND f.status NOT IN ('false_positive','ignored','duplicate')
 AND ($2::text[] IS NULL OR lower(regexp_replace(f.vulnclass,'[[:space:]_-]+','','g')) = ANY($2::text[]))
 ORDER BY va.finished_at DESC,f.id DESC LIMIT 8`, s.expID, classes)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []VerifiedMethod{}
	for rows.Next() {
		var item VerifiedMethod
		if err := rows.Scan(&item.FindingID, &item.TaskID, &item.AttemptID, &item.EvidenceVersion, &item.Category, &item.Summary, &item.Verifier); err != nil {
			return nil, err
		}
		out = append(out, item)
	}
	return out, rows.Err()
}
