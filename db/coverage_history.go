package db

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/url"
	"time"
)

func validateCoverageInheritanceTx(ctx context.Context, tx *sql.Tx, taskID int64, spec CoverageCheckSpec) error {
	if spec.InheritedAttemptID == nil {
		return nil
	}
	u, err := url.Parse(spec.TargetRef)
	if err != nil || u.Scheme != "https" || u.Host == "" || spec.PrincipalRef == "" || spec.PrincipalRef == "unknown" {
		return fmt.Errorf("%w: 继承需要明确的 HTTPS 目标和身份", ErrCoverageInput)
	}
	var valid bool
	err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM coverage_attempts a
 JOIN coverage_checks c ON c.id=a.check_id JOIN coverage_plans p ON p.id=c.plan_id
 JOIN exploration_nodes e ON e.id=a.evidence_node_id
 WHERE a.id=$1 AND p.task_id=$2 AND a.authority='machine_observed' AND a.state IN ('observed_no_issue','finding')
 AND c.target_ref=$3 AND c.principal_ref=$4 AND c.category=$5 AND c.test_id=$6 AND c.precondition_version=$7 AND c.prerequisites=$8
 AND `+coverageFreshSQL+`)`, *spec.InheritedAttemptID, taskID, spec.TargetRef, spec.PrincipalRef, spec.Category, spec.TestID, spec.PreconditionVersion, spec.Prerequisites).Scan(&valid)
	if err != nil {
		return err
	}
	if !valid {
		return fmt.Errorf("%w: 继承来源不匹配或证据已变化", ErrCoverageConflict)
	}
	return nil
}

type CoveragePlanPage struct {
	Items      []CoveragePlan `json:"items"`
	NextBefore *int64         `json:"next_before,string,omitempty"`
}

func (d *DB) CoveragePlans(ctx context.Context, taskID, before int64) (*CoveragePlanPage, error) {
	if taskID <= 0 || before < 0 {
		return nil, ErrCoverageInput
	}
	rows, err := d.QueryContext(ctx, `SELECT `+coveragePlanCols+` FROM coverage_plans WHERE task_id=$1 AND ($2::bigint=0 OR id<$2) ORDER BY id DESC LIMIT 51`, taskID, before)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := &CoveragePlanPage{Items: []CoveragePlan{}}
	for rows.Next() {
		p, err := scanCoveragePlan(rows)
		if err != nil {
			return nil, err
		}
		out.Items = append(out.Items, *p)
	}
	if len(out.Items) > 50 {
		out.Items = out.Items[:50]
		id := out.Items[49].ID
		out.NextBefore = &id
	}
	return out, rows.Err()
}

type CoverageAttempt struct {
	ID             int64           `json:"id,string"`
	Authority      string          `json:"authority"`
	Outcome        string          `json:"reported_outcome"`
	Reason         string          `json:"reason"`
	Actor          string          `json:"actor"`
	EvidenceNodeID *int64          `json:"evidence_node_id,string,omitempty"`
	Observation    json.RawMessage `json:"observation_ref,omitempty"`
	CreatedAt      time.Time       `json:"created_at"`
}
type CoverageAttemptPage struct {
	Items      []CoverageAttempt `json:"items"`
	NextBefore *int64            `json:"next_before,string,omitempty"`
}

func (d *DB) CoverageAttempts(ctx context.Context, taskID, checkID, before int64) (*CoverageAttemptPage, error) {
	if taskID <= 0 || checkID <= 0 || before < 0 {
		return nil, ErrCoverageInput
	}
	var exists bool
	if err := d.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM coverage_checks c JOIN coverage_plans p ON p.id=c.plan_id WHERE c.id=$1 AND p.task_id=$2)`, checkID, taskID).Scan(&exists); err != nil {
		return nil, err
	}
	if !exists {
		return nil, sql.ErrNoRows
	}
	rows, err := d.QueryContext(ctx, `SELECT id,authority,reported_outcome,reason,actor,evidence_node_id,observation_ref,created_at FROM coverage_attempts WHERE check_id=$1 AND ($2::bigint=0 OR id<$2) ORDER BY id DESC LIMIT 51`, checkID, before)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := &CoverageAttemptPage{Items: []CoverageAttempt{}}
	for rows.Next() {
		var a CoverageAttempt
		var observation []byte
		if err := rows.Scan(&a.ID, &a.Authority, &a.Outcome, &a.Reason, &a.Actor, &a.EvidenceNodeID, &observation, &a.CreatedAt); err != nil {
			return nil, err
		}
		a.Observation = observation
		out.Items = append(out.Items, a)
	}
	if len(out.Items) > 50 {
		out.Items = out.Items[:50]
		id := out.Items[49].ID
		out.NextBefore = &id
	}
	return out, rows.Err()
}
