package db

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"
)

// CoverageScopeEntry contains only fields that determine the scope snapshot.
// Source labels and reasons are not changes to the scope itself.
type CoverageScopeEntry struct {
	Kind         string  `json:"kind"`
	CompanyID    *int64  `json:"company_id,omitempty"`
	CollectionID *int64  `json:"collection_id,omitempty"`
	Domain       string  `json:"domain,omitempty"`
	Net          string  `json:"net,omitempty"`
	Value        string  `json:"value,omitempty"`
	AssetIDs     []int64 `json:"asset_ids,omitempty"`
}

type CoverageScopeChanges struct {
	Added   []CoverageScopeEntry `json:"added"`
	Removed []CoverageScopeEntry `json:"removed"`
}

// CoveragePlanDraft is a read-only editing snapshot, never a newly declared plan.
// All check specifications are returned, independently of ledger pagination.
type CoveragePlanDraft struct {
	Limits        CoverageLimits       `json:"limits"`
	Plan          *CoveragePlan        `json:"plan,omitempty"`
	ScopeRevision string               `json:"scope_revision"`
	ScopeStale    bool                 `json:"scope_stale"`
	Changes       CoverageScopeChanges `json:"changes"`
	Checks        []CoverageCheckSpec  `json:"checks"`
}

func coverageScopeChanges(previous, current json.RawMessage) (CoverageScopeChanges, error) {
	out := CoverageScopeChanges{Added: []CoverageScopeEntry{}, Removed: []CoverageScopeEntry{}}
	var before, after []CoverageScopeEntry
	if err := json.Unmarshal(previous, &before); err != nil {
		return out, fmt.Errorf("decode previous coverage scope: %w", err)
	}
	if err := json.Unmarshal(current, &after); err != nil {
		return out, fmt.Errorf("decode current coverage scope: %w", err)
	}
	key := func(entry CoverageScopeEntry) string {
		encoded, _ := json.Marshal(entry)
		return string(encoded)
	}
	remaining := make(map[string]int, len(before))
	for _, entry := range before {
		remaining[key(entry)]++
	}
	for _, entry := range after {
		k := key(entry)
		if remaining[k] > 0 {
			remaining[k]--
		} else {
			out.Added = append(out.Added, entry)
		}
	}
	for _, entry := range before {
		k := key(entry)
		if remaining[k] > 0 {
			out.Removed = append(out.Removed, entry)
			remaining[k]--
		}
	}
	return out, nil
}

func (d *DB) CoverageDraft(ctx context.Context, taskID int64) (*CoveragePlanDraft, error) {
	if taskID <= 0 {
		return nil, ErrCoverageInput
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	tx, err := d.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	var exists bool
	if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM tasks WHERE id=$1 AND deleted_at IS NULL AND archived_at IS NULL)`, taskID).Scan(&exists); err != nil {
		return nil, err
	}
	if !exists {
		return nil, sql.ErrNoRows
	}
	current, revision, err := coverageScopeTx(ctx, tx, taskID)
	if err != nil {
		return nil, err
	}
	out := &CoveragePlanDraft{Limits: CoverageLimits{MaxCoverageChecks}, ScopeRevision: revision, Checks: []CoverageCheckSpec{}}
	var plan CoveragePlan
	var previous json.RawMessage
	err = tx.QueryRowContext(ctx, `SELECT `+coveragePlanCols+`,scope_snapshot FROM coverage_plans WHERE task_id=$1 ORDER BY id DESC LIMIT 1`, taskID).
		Scan(&plan.ID, &plan.TaskID, &plan.Revision, &plan.ScopeRevision, &plan.Actor, &plan.CreatedAt, &previous)
	if err == sql.ErrNoRows {
		previous = json.RawMessage(`[]`)
	} else if err != nil {
		return nil, err
	} else {
		out.Plan = &plan
		out.ScopeStale = revision != plan.ScopeRevision
	}
	out.Changes, err = coverageScopeChanges(previous, current)
	if err != nil {
		return nil, err
	}
	if out.Plan != nil {
		rows, err := tx.QueryContext(ctx, `SELECT target_ref,principal_ref,category,test_id,precondition_version,prerequisites FROM coverage_checks WHERE plan_id=$1 ORDER BY id LIMIT $2`, plan.ID, MaxCoverageChecks+1)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var check CoverageCheckSpec
			if err = rows.Scan(&check.TargetRef, &check.PrincipalRef, &check.Category, &check.TestID, &check.PreconditionVersion, &check.Prerequisites); err != nil {
				rows.Close()
				return nil, err
			}
			out.Checks = append(out.Checks, check)
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return nil, err
		}
		if len(out.Checks) > MaxCoverageChecks {
			return nil, fmt.Errorf("%w: 原计划超过 1000 项，无法完整载入修订", ErrCoverageInput)
		}
	}
	return out, tx.Commit()
}
