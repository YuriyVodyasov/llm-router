// Package store persists node-local state in SQLite: identity, settings and
// (later phases) peer snapshots. The database is a startup cache.
package store

import (
	"context"
	"database/sql"
	"fmt"
	"sync/atomic"
	"time"
)

const (
	// busyTimeoutMS bounds how long a query waits on the SQLite write lock.
	busyTimeoutMS = 5000

	// maxClockSkew bounds how far ahead of the wall clock a settings stamp may
	// push this node's write clock: a peer whose clock runs wild must not drag
	// our clock — and therefore every future write of ours — into the far future;
	// beyond this window the observed stamp only wins its own key (ADR-005).
	maxClockSkew = 5 * time.Minute
)

// Store is a handle to the node's SQLite database. Safe for concurrent use.
type Store struct {
	db *sql.DB

	// settingsGen counts settings mutations (a local write or a remote merge
	// that changed a row). Announcement snapshots cache the converged table
	// against it: gossip would otherwise re-read a converged table on every sync tick.
	settingsGen atomic.Uint64

	// settingsClock is the highest settings stamp (unix nanos) this node has
	// issued or observed — an HLC with the counter folded into the nanosecond
	// resolution (see nextStamp/observeStamp).
	settingsClock atomic.Int64

	// now is the wall-clock seam for settings stamps (tests inject a clock).
	now func() time.Time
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
// connection pragmas ride the DSN so EVERY connection gets them — a second
// concurrent connection would otherwise default to busy_timeout=0 and fail
// with SQLITE_BUSY (fatal once the pool is raised).
//
// _txlock=immediate makes every explicit transaction take the write lock at
// BEGIN instead of promoting a read snapshot on the first write: a deferred
// read-then-write dies with SQLITE_BUSY_SNAPSHOT (517) when another
// connection commits in between, and busy_timeout does NOT retry 517 — the
// whole batch was dropped (P1-E).
func Open(ctx context.Context, path string) (*Store, error) {
	dsn := fmt.Sprintf(
		"%s?_pragma=busy_timeout(%d)&_pragma=journal_mode(WAL)&_pragma=foreign_keys(1)"+
			"&_pragma=synchronous(NORMAL)&_pragma=cache_size(-64000)&_txlock=immediate",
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

	err = migrateSchema(ctx, db)
	if err != nil {
		_ = db.Close()

		return nil, fmt.Errorf("migrate schema: %w", err)
	}

	err = repairIdentityTwins(ctx, db)
	if err != nil {
		_ = db.Close()

		return nil, fmt.Errorf("repair identity: %w", err)
	}

	err = db.PingContext(ctx)
	if err != nil {
		_ = db.Close()

		return nil, fmt.Errorf("ping sqlite: %w", err)
	}

	opened := &Store{db: db, settingsGen: atomic.Uint64{}, settingsClock: atomic.Int64{}, now: time.Now}

	err = opened.seedSettingsClock(ctx)
	if err != nil {
		_ = db.Close()

		return nil, err
	}

	return opened, nil
}

// SettingsGen returns how many times settings have changed locally; a
// consumer that caches the settings table for a generation can skip
// re-reading the announced snapshot while the value is unchanged.
func (s *Store) SettingsGen() uint64 {
	return s.settingsGen.Load()
}

// Close closes the database; safe to register with pkg/closer.
func (s *Store) Close(ctx context.Context) error {
	// Best-effort WAL checkpoint; a canceled/expired ctx skips it. That is
	// tolerated (the driver checkpoints the WAL when the last connection
	// closes anyway) and must never mask the close error, so a failed
	// checkpoint is swallowed.
	var busy, log, checkpointed int

	_ = s.db.QueryRowContext(ctx, "PRAGMA wal_checkpoint(TRUNCATE)").Scan(&busy, &log, &checkpointed)

	err := s.db.Close()
	if err != nil {
		return fmt.Errorf("close store: %w", err)
	}

	return nil
}
