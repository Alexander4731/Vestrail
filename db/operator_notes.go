package db

import (
	"context"
	"database/sql"
	"errors"
)

var ErrOperatorNoteConflict = errors.New("request ID already belongs to a different operator note")
var ErrOperatorNoteSession = errors.New("main session is unavailable")

func (s *ExplorationStore) SaveOperatorNote(ctx context.Context, seg int, requestID, text string) (Activity, bool, error) {
	var note Activity
	note.MainSeg, note.Worker, note.Kind, note.Summary = &seg, "mainagent", "operator_note", text
	err := s.db.QueryRowContext(ctx, `
INSERT INTO activity (exploration_id, worker, kind, summary, metadata, main_seg)
SELECT $1, 'mainagent', 'operator_note', $3, jsonb_build_object('request_id',$4::text), $2
WHERE EXISTS (SELECT FROM tasks WHERE exploration_id=$1 AND deleted_at IS NULL)
  AND ($2=0 OR EXISTS (SELECT FROM main_sessions WHERE exploration_id=$1 AND seq=$2))
ON CONFLICT (exploration_id, (metadata->>'request_id')) WHERE kind='operator_note' DO NOTHING
RETURNING id,created_at`, s.expID, seg, text, requestID).Scan(&note.ID, &note.CreatedAt)
	if !errors.Is(err, sql.ErrNoRows) {
		return note, err == nil, err
	}
	var previousSeg int
	var previousText string
	err = s.db.QueryRowContext(ctx, `SELECT id,created_at,main_seg,summary FROM activity
WHERE exploration_id=$1 AND kind='operator_note' AND metadata->>'request_id'=$2`,
		s.expID, requestID).Scan(&note.ID, &note.CreatedAt, &previousSeg, &previousText)
	if errors.Is(err, sql.ErrNoRows) {
		return Activity{}, false, ErrOperatorNoteSession
	}
	if err == nil && (seg != previousSeg || text != previousText) {
		return Activity{}, false, ErrOperatorNoteConflict
	}
	return note, false, err
}
