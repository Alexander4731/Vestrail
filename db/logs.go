package db

import (
	"context"
	"slices"
	"time"
)

type DBLog struct {
	ID        int64
	CreatedAt time.Time
	Level     string
	Tag       string
	Text      string
	BootID    string
	BootSeq   int64
}

func (d *DB) InsertLog(ctx context.Context, level, tag, text, bootID string, seq int64) (int64, error) {
	var id int64
	err := d.QueryRowContext(ctx, "INSERT INTO server_logs(level,tag,text,boot_id,boot_seq) VALUES($1,$2,$3,$4,$5) RETURNING id",
		level, tag, text, bootID, seq).Scan(&id)
	return id, err
}

const logColumns = "id, created_at, level, tag, text, boot_id, boot_seq"

func (d *DB) RecentLogs(ctx context.Context, limit int) ([]*DBLog, error) {
	rows, err := d.readLogs(ctx, "SELECT "+logColumns+" FROM server_logs ORDER BY id DESC LIMIT $1", limit)
	slices.Reverse(rows)
	return rows, err
}

func (d *DB) ListLogsBefore(ctx context.Context, beforeID int64, limit int) ([]*DBLog, error) {
	rows, err := d.readLogs(ctx, "SELECT "+logColumns+" FROM server_logs WHERE id < $1 ORDER BY id DESC LIMIT $2", beforeID, limit)
	slices.Reverse(rows)
	return rows, err
}

func (d *DB) ListLogsAfter(ctx context.Context, afterID int64, limit int) ([]*DBLog, error) {
	return d.readLogs(ctx, "SELECT "+logColumns+" FROM server_logs WHERE id > $1 ORDER BY id LIMIT $2", afterID, limit)
}

func (d *DB) readLogs(ctx context.Context, query string, args ...any) ([]*DBLog, error) {
	rows, err := d.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []*DBLog
	for rows.Next() {
		var line DBLog
		if err := rows.Scan(&line.ID, &line.CreatedAt, &line.Level, &line.Tag, &line.Text, &line.BootID, &line.BootSeq); err != nil {
			return nil, err
		}
		result = append(result, &line)
	}
	return result, rows.Err()
}
