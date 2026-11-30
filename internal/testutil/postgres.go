package testutil

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"time"
)

// RunPostgresSuite serializes suites that clean up a shared disposable database.
// The pinned session releases its advisory lock before the caller exits.
func RunPostgresSuite(dsn string, run func() int) int {
	if dsn == "" {
		return run()
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		fmt.Fprintln(os.Stderr, "open PostgreSQL test database failed")
		return 1
	}
	defer db.Close()

	connect, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, err := db.Conn(connect)
	if err != nil {
		fmt.Fprintln(os.Stderr, "connect to PostgreSQL test database failed")
		return 1
	}
	defer conn.Close()

	const suiteLock = 7337741002
	if _, err := conn.ExecContext(context.Background(), "SELECT pg_advisory_lock($1)", int64(suiteLock)); err != nil {
		fmt.Fprintln(os.Stderr, "acquire PostgreSQL test suite lock failed")
		return 1
	}
	code := run()
	unlock, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()
	if _, err := conn.ExecContext(unlock, "SELECT pg_advisory_unlock($1)", int64(suiteLock)); err != nil {
		fmt.Fprintln(os.Stderr, "release PostgreSQL test suite lock failed")
		return 1
	}
	return code
}
