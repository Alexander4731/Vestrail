package db

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
)

const (
	runtimeLockKey      int64 = 7337741003
	runtimeLockInterval       = 5 * time.Second
	runtimeLockTimeout        = 30 * time.Second
)

var ErrRuntimeLockHeld = errors.New("已有实例正在运行此数据库的任务")
var ErrRuntimeLockLost = errors.New("运行实例锁连接丢失")

type RuntimeLock struct {
	conn   *pgx.Conn
	cancel context.CancelFunc
	done   chan struct{}
	once   sync.Once
}

// AcquireRuntimeLock pins exclusive runtime ownership to a dedicated PostgreSQL
// session. Losing that session cancels execution rather than silently reacquiring.
func (d *DB) AcquireRuntimeLock(ctx context.Context, lost func(error)) (*RuntimeLock, error) {
	if d.dsn == "" {
		return nil, errors.New("数据库连接配置不可用，无法获取运行锁")
	}
	conn, err := pgx.Connect(ctx, d.dsn)
	if err != nil {
		return nil, err
	}
	var acquired bool
	if err := conn.QueryRow(ctx, `SELECT pg_try_advisory_lock($1)`, runtimeLockKey).Scan(&acquired); err != nil || !acquired {
		closeCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = conn.Close(closeCtx)
		if err != nil {
			return nil, err
		}
		return nil, ErrRuntimeLockHeld
	}
	monitor, cancel := context.WithCancel(ctx)
	lock := &RuntimeLock{conn: conn, cancel: cancel, done: make(chan struct{})}
	go func() {
		defer close(lock.done)
		ticker := time.NewTicker(runtimeLockInterval)
		defer ticker.Stop()
		for {
			select {
			case <-monitor.Done():
				return
			case <-ticker.C:
				ping, stop := context.WithTimeout(monitor, runtimeLockTimeout)
				err := conn.Ping(ping)
				stop()
				if err != nil {
					if monitor.Err() == nil && lost != nil {
						lost(fmt.Errorf("%w: %w", ErrRuntimeLockLost, err))
					}
					return
				}
			}
		}
	}()
	return lock, nil
}

func (l *RuntimeLock) Close() {
	l.once.Do(func() {
		l.cancel()
		<-l.done
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = l.conn.Close(ctx)
	})
}
