package db

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"sort"

	"github.com/Alexander4731/Vestrail/kernel"
)

var ErrFindingDuplicate = errors.New("重复关联无效：须为同任务发现，不能关联自身或形成循环")

// SetFindingDuplicate keeps both records and uses the existing notification
// transaction. Zero unlinks and restores the status preceding the link.
func (d *DB) SetFindingDuplicate(ctx context.Context, id, target int64) error {
	if id <= 0 || target < 0 || id == target {
		return ErrFindingDuplicate
	}
	return d.WithEvidenceTx(ctx, func(tx *sql.Tx) error {
		var taskID *int64
		if err := tx.QueryRowContext(ctx, `SELECT task_id FROM findings WHERE id=$1`, id).Scan(&taskID); err != nil {
			return err
		}
		if taskID == nil {
			return ErrFindingDuplicate
		}
		if err := LockTaskEvidenceTx(ctx, tx, *taskID); err != nil {
			return err
		}
		var status string
		var previous sql.NullString
		var linked *int64
		if err := tx.QueryRowContext(ctx, `SELECT status,duplicate_previous_status,duplicate_of FROM findings WHERE id=$1 FOR UPDATE`, id).Scan(&status, &previous, &linked); err != nil {
			return err
		}
		if target == 0 {
			if linked == nil {
				return nil
			}
			restore := previous.String
			if restore == "" || restore == FindingDuplicate {
				restore = FindingPending
			}
			if _, _, _, _, err := SetFindingStatusTx(ctx, tx, id, restore); err != nil {
				return err
			}
			_, err := tx.ExecContext(ctx, `UPDATE findings SET duplicate_of=NULL,duplicate_previous_status=NULL WHERE id=$1`, id)
			return err
		}
		var targetTask *int64
		if err := tx.QueryRowContext(ctx, `SELECT task_id FROM findings WHERE id=$1 FOR UPDATE`, target).Scan(&targetTask); err != nil {
			return err
		}
		if targetTask == nil || *targetTask != *taskID {
			return ErrFindingDuplicate
		}
		var cycle bool
		if err := tx.QueryRowContext(ctx, `WITH RECURSIVE chain AS (SELECT id,duplicate_of FROM findings WHERE id=$1 UNION SELECT f.id,f.duplicate_of FROM findings f JOIN chain c ON f.id=c.duplicate_of) SELECT EXISTS(SELECT 1 FROM chain WHERE id=$2)`, target, id).Scan(&cycle); err != nil {
			return err
		}
		if cycle {
			return ErrFindingDuplicate
		}
		if linked == nil {
			if _, err := tx.ExecContext(ctx, `UPDATE findings SET duplicate_previous_status=$2 WHERE id=$1`, id, status); err != nil {
				return err
			}
		}
		if _, _, _, _, err := SetFindingStatusTx(ctx, tx, id, FindingDuplicate); err != nil {
			return err
		}
		_, err := tx.ExecContext(ctx, `UPDATE findings SET duplicate_of=$2 WHERE id=$1`, id, target)
		return err
	})
}

type FindingDuplicateCandidate struct {
	ID      int64   `json:"id,string"`
	Summary string  `json:"summary"`
	Score   float64 `json:"score"`
	Reason  string  `json:"reason"`
}

func (d *DB) FindingDuplicateCandidates(ctx context.Context, id int64) ([]FindingDuplicateCandidate, error) {
	f, err := d.GetFinding(id)
	if err != nil {
		return nil, err
	}
	if f == nil {
		return nil, sql.ErrNoRows
	}
	out := []FindingDuplicateCandidate{}
	if f.TaskID == nil {
		return out, nil
	}
	rows, err := d.QueryContext(ctx, `SELECT id,summary,vulnclass,asset_ids FROM findings WHERE task_id=$1 AND id<>$2 AND duplicate_of IS NULL ORDER BY id DESC LIMIT 500`, *f.TaskID, id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var candidate FindingDuplicateCandidate
		var class string
		var assets []byte
		if err := rows.Scan(&candidate.ID, &candidate.Summary, &class, &assets); err != nil {
			return nil, err
		}
		candidate.Score = kernel.IntentSimilarity(f.Summary, candidate.Summary)
		if candidate.Score < 0.55 || class != f.VulnClass {
			continue
		}
		targets, other := kernel.IntentTargets(f.Summary), kernel.IntentTargets(candidate.Summary)
		match := false
		for target := range targets {
			match = match || other[target]
		}
		if !match && len(f.AssetIDs) > 0 {
			var otherAssets []int64
			if err := json.Unmarshal(assets, &otherAssets); err != nil {
				return nil, err
			}
			for _, asset := range f.AssetIDs {
				for _, other := range otherAssets {
					match = match || asset == other
				}
			}
		}
		if !match {
			continue
		}
		candidate.Reason = "同任务、同类别、共同目标，描述相似；需人工确认"
		out = append(out, candidate)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Score > out[j].Score })
	if len(out) > 10 {
		out = out[:10]
	}
	return out, nil
}

type FindingCounts struct {
	Registered int `json:"registered"`
	Duplicates int `json:"duplicates"`
	Unmarked   int `json:"unmarked"`
}

func (d *DB) TaskFindingCounts(ctx context.Context, taskID int64) (FindingCounts, error) {
	var out FindingCounts
	err := d.QueryRowContext(ctx, `SELECT count(*),count(*) FILTER(WHERE status='duplicate') FROM findings WHERE task_id=$1`, taskID).Scan(&out.Registered, &out.Duplicates)
	out.Unmarked = out.Registered - out.Duplicates
	return out, err
}
