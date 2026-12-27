package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

// Setting is one cluster/node setting with its replicated write metadata.
// UpdatedAt (HLC, unix nanos) orders writes — later wins; Version is a per-key
// counter and tiebreak below the stamp; Writer and Value make the order total.
type Setting struct {
	Key       string    `json:"key"`
	Value     string    `json:"value"`
	Version   uint64    `json:"version"`
	Writer    string    `json:"writer"`
	UpdatedAt time.Time `json:"updated_at"`
}

// GetSetting returns the stored setting; found is false when absent.
func (s *Store) GetSetting(ctx context.Context, key string) (Setting, bool, error) {
	const settingsQuery = `SELECT value, version, writer, updated_at FROM settings WHERE key = ?`

	var (
		value      string
		version    uint64
		writer     string
		updatedAtN int64
	)

	err := s.db.QueryRowContext(ctx, settingsQuery, key).Scan(&value, &version, &writer, &updatedAtN)
	if errors.Is(err, sql.ErrNoRows) {
		var zero Setting

		return zero, false, nil
	}

	if err != nil {
		return Setting{}, false, fmt.Errorf("read setting %q: %w", key, err)
	}

	return Setting{
		Key:       key,
		Value:     value,
		Version:   version,
		Writer:    writer,
		UpdatedAt: time.Unix(0, updatedAtN),
	}, true, nil
}

// Settings returns all stored settings ordered by key — the snapshot carried
// in NodeState announcements.
func (s *Store) Settings(ctx context.Context) ([]Setting, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT key, value, version, writer, updated_at FROM settings ORDER BY key`)
	if err != nil {
		return nil, fmt.Errorf("list settings: %w", err)
	}

	defer func() { _ = rows.Close() }()

	var out []Setting

	for rows.Next() {
		var (
			setting    Setting
			updatedAtN int64
		)

		scanErr := rows.Scan(&setting.Key, &setting.Value, &setting.Version, &setting.Writer, &updatedAtN)
		if scanErr != nil {
			return nil, fmt.Errorf("scan setting: %w", scanErr)
		}

		setting.UpdatedAt = time.Unix(0, updatedAtN)

		out = append(out, setting)
	}

	err = rows.Err()
	if err != nil {
		return nil, fmt.Errorf("iterate settings: %w", err)
	}

	return out, nil
}

// PutSetting upserts the value with a monotonic version and this node's writer
// stamp for replicated conflict resolution. The version bump is atomic inside
// the single upsert statement (a fresh key starts at 1, an existing row advances
// by exactly one while the write lock is held) — a non-monotonic version corrupts
// the LWW tiebreak. The winning write is ordered by the HLC stamp, not the
// version: ordering by it would let a chatty node reject a later write from a
// quiet one (P1-B).
func (s *Store) PutSetting(ctx context.Context, key, value, writer string) (Setting, error) {
	stamp := s.nextStamp()

	const upsert = `
INSERT INTO settings (key, value, version, writer, updated_at) VALUES (?, ?, 1, ?, ?)
ON CONFLICT(key) DO UPDATE SET
	value = excluded.value, version = settings.version + 1, writer = excluded.writer, updated_at = excluded.updated_at
RETURNING version
`

	var version uint64

	err := s.db.QueryRowContext(ctx, upsert, key, value, writer, stamp).Scan(&version)
	if err != nil {
		return Setting{}, fmt.Errorf("write setting %q: %w", key, err)
	}

	s.settingsGen.Add(1)

	return Setting{Key: key, Value: value, Version: version, Writer: writer, UpdatedAt: time.Unix(0, stamp)}, nil
}

// nextStamp returns the stamp for a local settings write: the wall clock, but
// never at or below the highest stamp this node has issued or observed. The
// strict monotonicity makes "last writer wins" mean "the write that happened
// after the other", not "the node that wrote most often".
func (s *Store) nextStamp() int64 {
	wall := s.now().UnixNano()

	for {
		last := s.settingsClock.Load()

		next := max(wall, last+1)

		if s.settingsClock.CompareAndSwap(last, next) {
			return next
		}
	}
}

// observeStamp folds a peer's stamp into the local clock so any write this
// node issues afterwards sorts strictly after the observed one (HLC causality).
// A stamp more than maxClockSkew in the future is clamped, and the clamped
// value is NOT written back — rewriting it would change the row's identity and
// make the two sides churn forever.
func (s *Store) observeStamp(stamp int64) {
	stamp = min(stamp, s.now().Add(maxClockSkew).UnixNano())

	for {
		last := s.settingsClock.Load()
		if stamp <= last {
			return
		}

		if s.settingsClock.CompareAndSwap(last, stamp) {
			return
		}
	}
}

// seedSettingsClock starts the clock at the highest stamp already stored, so a
// restart — or a restored/cloned node.db — never issues stamps below rows it
// already holds. Without the seed a backward clock step (NTP correction, VM
// resume) would make this node's own rows un-winnable (P2-S).
func (s *Store) seedSettingsClock(ctx context.Context) error {
	var highest sql.NullInt64

	err := s.db.QueryRowContext(ctx, `SELECT MAX(updated_at) FROM settings`).Scan(&highest)
	if err != nil {
		return fmt.Errorf("read highest settings stamp: %w", err)
	}

	if highest.Valid {
		s.observeStamp(highest.Int64)
	}

	return nil
}

// mergeOne applies a single remote setting inside tx, last-writer-wins. An
// empty key is skipped silently and the HLC stamp is observed inside the helper,
// so an empty-key skip never advances the clock. The transaction is IMMEDIATE:
// a deferred read-then-write dies with SQLITE_BUSY_SNAPSHOT (not retried by
// busy_timeout) when another connection commits in between — the row would be
// dropped silently.
func (s *Store) mergeOne(ctx context.Context, tx *sql.Tx, remote Setting) (bool, error) {
	if remote.Key == "" {
		return false, nil
	}

	s.observeStamp(remote.UpdatedAt.UnixNano())

	var (
		value      string
		version    uint64
		writer     string
		updatedAtN int64
	)

	err := tx.QueryRowContext(ctx,
		`SELECT value, version, writer, updated_at FROM settings WHERE key = ?`,
		remote.Key).Scan(&value, &version, &writer, &updatedAtN)

	switch {
	case errors.Is(err, sql.ErrNoRows):
		// absent locally — any well-formed remote applies
	case err != nil:
		return false, fmt.Errorf("read setting %q for merge: %w", remote.Key, err)
	default:
		local := Setting{
			Key:       remote.Key,
			Value:     value,
			Version:   version,
			Writer:    writer,
			UpdatedAt: time.Unix(0, updatedAtN),
		}

		if !remoteWins(local, remote) {
			return false, nil
		}
	}

	const upsert = `
INSERT INTO settings (key, value, version, writer, updated_at) VALUES (?, ?, ?, ?, ?)
ON CONFLICT(key) DO UPDATE SET
	value = excluded.value, version = excluded.version, writer = excluded.writer, updated_at = excluded.updated_at
`

	_, err = tx.ExecContext(ctx, upsert,
		remote.Key, remote.Value, remote.Version, remote.Writer, remote.UpdatedAt.UnixNano())
	if err != nil {
		return false, fmt.Errorf("merge setting %q: %w", remote.Key, err)
	}

	return true, nil
}

// MergeRemoteSetting applies a setting received from a peer last-writer-wins:
// the later HLC stamp wins, a tie breaks by higher Version, then by the
// lexicographically greater Writer, then by the lexicographically greater
// Value (see remoteWins for why the last two keys are mandatory). The winning
// row is stored verbatim (no local version bump), so replicas converge to
// identical content. changed reports whether the local row was updated.
func (s *Store) MergeRemoteSetting(ctx context.Context, remote Setting) (bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("begin tx: %w", err)
	}

	defer func() { _ = tx.Rollback() }()

	changed, err := s.mergeOne(ctx, tx, remote)
	if err != nil {
		return false, err
	}

	if !changed {
		return false, nil
	}

	err = tx.Commit()
	if err != nil {
		return false, fmt.Errorf("commit merged setting %q: %w", remote.Key, err)
	}

	s.settingsGen.Add(1)

	return true, nil
}

// MergeRemoteSettings applies a batch of remote settings in a single
// transaction, merging each last-writer-wins. It returns how many rows were
// updated. On any error the transaction is rolled back and the returned
// count is 0 — the count is only meaningful on success.
func (s *Store) MergeRemoteSettings(ctx context.Context, remotes []Setting) (int, error) {
	if len(remotes) == 0 {
		return 0, nil
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, fmt.Errorf("begin tx: %w", err)
	}

	defer func() { _ = tx.Rollback() }()

	changed := 0

	for _, remote := range remotes {
		ok, err := s.mergeOne(ctx, tx, remote)
		if err != nil {
			return 0, err
		}

		if ok {
			changed++
		}
	}

	err = tx.Commit()
	if err != nil {
		return 0, fmt.Errorf("commit merged settings: %w", err)
	}

	if changed > 0 {
		s.settingsGen.Add(1)
	}

	return changed, nil
}

// remoteWins reports whether remote beats local under last-writer-wins.
// The comparison order is (UpdatedAt, Version, Writer, Value): the stamp comes
// first because that is what "last writer" means (ordering by Version first was
// version-dominance, P1-B); Version stays as a tiebreak under the stamp; Writer
// and Value close the order so replicas with the same (stamp, version, writer)
// but different values still converge (P1-C).
func remoteWins(local, remote Setting) bool {
	if !remote.UpdatedAt.Equal(local.UpdatedAt) {
		return remote.UpdatedAt.After(local.UpdatedAt)
	}

	if remote.Version != local.Version {
		return remote.Version > local.Version
	}

	if remote.Writer != local.Writer {
		return remote.Writer > local.Writer
	}

	return remote.Value > local.Value
}
