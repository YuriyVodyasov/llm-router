// Package store persists node-local state in SQLite. The database is a
// startup cache — the live truth lives with the running node and its peers.
package store

import (
	"context"
	"database/sql"
	"fmt"
	"sync/atomic"
)

// busyTimeoutMS bounds how long a query waits on the SQLite write lock.
const busyTimeoutMS = 5000

// Store is a handle to the node's SQLite database. Safe for concurrent use.
type Store struct {
	db *sql.DB

	// settingsGen counts settings mutations; announcement snapshots cache the
	// converged table against it.
	settingsGen atomic.Uint64
}

// schema is applied idempotently on every open.
const schema = `
CREATE TABLE IF NOT EXISTS identity (
	id          TEXT PRIMARY KEY,
	hostname    TEXT NOT NULL,
	fingerprint TEXT NOT NULL DEFAULT '',
	created_at  INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS settings (
	key        TEXT PRIMARY KEY,
	value      TEXT NOT NULL,
	version    INTEGER NOT NULL,
	writer     TEXT NOT NULL DEFAULT '',
	updated_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS peers (
	id         TEXT PRIMARY KEY,
	addr       TEXT NOT NULL,
	gen        INTEGER NOT NULL,
	state_json TEXT NOT NULL DEFAULT '',
	last_seen  INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS events (
	id      INTEGER PRIMARY KEY AUTOINCREMENT,
	ts      INTEGER NOT NULL,
	action  TEXT NOT NULL,
	reason  TEXT NOT NULL,
	model   TEXT NOT NULL,
	target  TEXT NOT NULL
);
`

// Open creates or opens the database at path and applies the schema. The
// connection pragmas ride the DSN so every connection gets them.
func Open(ctx context.Context, path string) (*Store, error) {
	dsn := fmt.Sprintf(
		"%s?_pragma=busy_timeout(%d)&_pragma=journal_mode(WAL)&_pragma=foreign_keys(1)"+
			"&_pragma=synchronous(NORMAL)&_pragma=cache_size(-64000)",
		path, busyTimeoutMS,
	)

	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("open sqlite %s: %w", path, err)
	}

	_, err = db.ExecContext(ctx, schema)
	if err != nil {
		_ = db.Close()

		return nil, fmt.Errorf("apply schema: %w", err)
	}

	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)

	err = migrateSettingsWriter(ctx, db)
	if err != nil {
		_ = db.Close()

		return nil, fmt.Errorf("migrate settings: %w", err)
	}

	err = migrateIdentityFingerprint(ctx, db)
	if err != nil {
		_ = db.Close()

		return nil, fmt.Errorf("migrate identity: %w", err)
	}

	err = db.PingContext(ctx)
	if err != nil {
		_ = db.Close()

		return nil, fmt.Errorf("ping sqlite: %w", err)
	}

	return &Store{db: db, settingsGen: atomic.Uint64{}}, nil
}

// SettingsGen returns how many times settings have changed locally, so a
// consumer caching the announced snapshot can skip re-reads while it is unchanged.
func (s *Store) SettingsGen() uint64 {
	return s.settingsGen.Load()
}

// Close closes the database; safe to register with pkg/closer.
func (s *Store) Close(_ context.Context) error {
	err := s.db.Close()
	if err != nil {
		return fmt.Errorf("close store: %w", err)
	}

	return nil
}
