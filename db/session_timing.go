package db

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

type SessionTiming struct {
	QueuedAt  time.Time  `json:"queued_at"`
	StartedAt *time.Time `json:"started_at,omitempty"`
	EndedAt   *time.Time `json:"ended_at,omitempty"`
}

func (s *ExplorationStore) WorkerSessionTiming(ctx context.Context, nodeID int64) (*SessionTiming, error) {
	var timing SessionTiming
	err := s.db.QueryRowContext(ctx, `
SELECT n.created_at, first_step.started_at,
       CASE WHEN n.state='running' THEN NULL
            ELSE COALESCE(n.completed_at, last_step.ended_at) END
FROM exploration_nodes n
LEFT JOIN LATERAL (
  SELECT a.created_at AS started_at FROM activity a
  WHERE a.exploration_id=n.exploration_id AND a.node_id=n.id
    AND a.worker LIKE 'work#%' AND a.kind NOT IN ('user','operator_note')
  ORDER BY a.id LIMIT 1
) first_step ON true
LEFT JOIN LATERAL (
  SELECT a.created_at AS ended_at FROM activity a
  WHERE a.exploration_id=n.exploration_id AND a.node_id=n.id
    AND a.worker LIKE 'work#%' AND a.kind NOT IN ('user','operator_note')
  ORDER BY a.id DESC LIMIT 1
) last_step ON first_step.started_at IS NOT NULL
WHERE n.exploration_id=$1 AND n.id=$2 AND n.kind='intent'`, s.expID, nodeID).
		Scan(&timing.QueuedAt, &timing.StartedAt, &timing.EndedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return &timing, err
}
