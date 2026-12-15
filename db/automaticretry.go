package db

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
)

// AutomaticRetryPolicy controls model-call recovery independently of the
// per-provider retry layers. Attempts counts retries after the initial call;
// zero keeps retrying until the caller's execution budget or cancellation.
type AutomaticRetryPolicy struct {
	Enabled          bool `json:"enabled"`
	Attempts         int  `json:"attempts"`
	IntervalMS       int  `json:"interval_ms"`
	RequestTimeoutMS int  `json:"request_timeout_ms"`
	Notify           bool `json:"notify"`
	NotifyIntervalMS int  `json:"notify_interval_ms"`
}

func (p AutomaticRetryPolicy) Clamped() AutomaticRetryPolicy {
	if p.Attempts < 0 {
		p.Attempts = 20
	}
	p.Attempts = min(p.Attempts, 10000)
	if p.IntervalMS <= 0 {
		p.IntervalMS = 5000
	}
	if p.RequestTimeoutMS <= 0 {
		p.RequestTimeoutMS = 60000
	}
	if p.NotifyIntervalMS <= 0 {
		p.NotifyIntervalMS = 300000
	}
	p.IntervalMS = min(p.IntervalMS, 3600000)
	p.RequestTimeoutMS = min(p.RequestTimeoutMS, 300000)
	p.NotifyIntervalMS = min(p.NotifyIntervalMS, 3600000)
	return p
}

func taskAutomaticRetryKey(taskID int64) string {
	return fmt.Sprintf("task_llm_retry_policy/%d", taskID)
}

// A null task override inherits the global policy. Reuse the settings store;
// the policy contains only operational controls, not task or credential data.
func (d *DB) TaskAutomaticRetryPolicy(ctx context.Context, taskID int64) (*AutomaticRetryPolicy, error) {
	raw, ok, err := d.GetSettingContext(ctx, taskAutomaticRetryKey(taskID))
	if err != nil || !ok || raw == "" || raw == "null" {
		return nil, err
	}
	var p AutomaticRetryPolicy
	if err := json.Unmarshal([]byte(raw), &p); err != nil {
		return nil, err
	}
	p = p.Clamped()
	return &p, nil
}

func (d *DB) SetTaskAutomaticRetryPolicy(taskID int64, policy *AutomaticRetryPolicy) error {
	if policy != nil {
		p := policy.Clamped()
		policy = &p
	}
	raw, err := json.Marshal(policy)
	if err != nil {
		return err
	}
	return d.SetSetting(taskAutomaticRetryKey(taskID), string(raw))
}

// Reprobe only a member of the unchanged exhausted chain. The task row lock
// and revision guard keep a late recovery from overwriting a manual model switch.
func (d *DB) ReprobeTaskLLMProfile(taskID, profileID, revision int64) (bool, error) {
	tx, err := d.Begin()
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	var active sql.NullInt64
	var currentRevision int64
	if err := tx.QueryRow(`SELECT active_llm_profile_id,llm_chain_revision FROM tasks WHERE id=$1 AND deleted_at IS NULL FOR UPDATE`, taskID).Scan(&active, &currentRevision); err != nil {
		return false, err
	}
	if active.Valid || currentRevision != revision {
		return false, nil
	}
	result, err := tx.Exec(`UPDATE task_llm_profiles SET status='ready',last_error=NULL,exhausted_at=NULL WHERE task_id=$1 AND profile_id=$2 AND status='quota_exhausted'`, taskID, profileID)
	if err != nil {
		return false, err
	}
	if changed, err := result.RowsAffected(); err != nil || changed == 0 {
		return false, err
	}
	if _, err := tx.Exec(`UPDATE tasks SET active_llm_profile_id=$2,llm_profile_id=$2,llm_chain_revision=llm_chain_revision+1 WHERE id=$1`, taskID, profileID); err != nil {
		return false, err
	}
	return true, tx.Commit()
}
