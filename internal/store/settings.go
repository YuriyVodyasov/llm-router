package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"time"
)

// Setting is one cluster/node setting. Version is a monotonic counter that every
// local write bumps; Writer records the producing node so replicated merges have a
// deterministic final tiebreak.
type Setting struct {
	Key       string    `json:"key"`
	Value     string    `json:"value"`
	Version   uint64    `json:"version"`
	Writer    string    `json:"writer"`
	UpdatedAt time.Time `json:"updated_at"`
}

// migrateSettingsWriter adds the writer column to settings tables created by
// older versions of the schema (idempotent, no-op when already present).
func migrateSettingsWriter(ctx context.Context, db *sql.DB) error {
	rows, err := db.QueryContext(ctx, `PRAGMA table_info(settings)`)
	if err != nil {
		return fmt.Errorf("inspect settings table: %w", err)
	}

	defer func() { _ = rows.Close() }()

	var hasWriter bool

	for rows.Next() {
		var (
			cid       int
			name      string
			ctype     string
			notNull   int
			dfltValue any
			pk        int
		)

		err = rows.Scan(&cid, &name, &ctype, &notNull, &dfltValue, &pk)
		if err != nil {
			return fmt.Errorf("scan settings columns: %w", err)
		}

		if name == "writer" {
			hasWriter = true
		}
	}

	err = rows.Err()
	if err != nil {
		return fmt.Errorf("list settings columns: %w", err)
	}

	if hasWriter {
		return nil
	}

	_, err = db.ExecContext(ctx, `ALTER TABLE settings ADD COLUMN writer TEXT NOT NULL DEFAULT ''`)
	if err != nil {
		return fmt.Errorf("add writer column: %w", err)
	}

	slog.Info("store: migrated settings table: added writer column")

	return nil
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
// stamp. The version bump is atomic inside the single statement (held under the
// write lock); the blind in-statement increment — not a CAS form — is the
// loop-free guarantee since no caller supplies an expected version.
func (s *Store) PutSetting(ctx context.Context, key, value, writer string) (Setting, error) {
	now := time.Now()

	const upsert = `
INSERT INTO settings (key, value, version, writer, updated_at) VALUES (?, ?, 1, ?, ?)
ON CONFLICT(key) DO UPDATE SET
	value = excluded.value, version = settings.version + 1, writer = excluded.writer, updated_at = excluded.updated_at
RETURNING version
`

	var version uint64

	err := s.db.QueryRowContext(ctx, upsert, key, value, writer, now.UnixNano()).Scan(&version)
	if err != nil {
		return Setting{}, fmt.Errorf("write setting %q: %w", key, err)
	}

	s.settingsGen.Add(1)

	return Setting{Key: key, Value: value, Version: version, Writer: writer, UpdatedAt: now}, nil
}

// MergeRemoteSetting applies a setting from a peer last-writer-wins: higher
// version wins, ties break by newer UpdatedAt then greater Writer. The winner is
// stored verbatim (no local bump) so replicas converge identically.
func (s *Store) MergeRemoteSetting(ctx context.Context, remote Setting) (bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("begin tx: %w", err)
	}

	defer func() { _ = tx.Rollback() }()

	var (
		value      string
		version    uint64
		writer     string
		updatedAtN int64
	)

	err = tx.QueryRowContext(ctx,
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

	err = tx.Commit()
	if err != nil {
		return false, fmt.Errorf("commit merged setting %q: %w", remote.Key, err)
	}

	s.settingsGen.Add(1)

	return true, nil
}

// MergeRemoteSettings applies a batch of remote settings in a single
// transaction, each last-writer-wins. Returns how many rows changed.
//
//nolint:funlen,cyclop // batch merges many rows in one TX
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
		if remote.Key == "" {
			continue
		}

		var (
			value      string
			version    uint64
			writer     string
			updatedAtN int64
		)

		err = tx.QueryRowContext(ctx,
			`SELECT value, version, writer, updated_at FROM settings WHERE key = ?`,
			remote.Key).Scan(&value, &version, &writer, &updatedAtN)

		switch {
		case errors.Is(err, sql.ErrNoRows):
		case err != nil:
			return changed, fmt.Errorf("read setting %q for merge: %w", remote.Key, err)
		default:
			local := Setting{
				Key:       remote.Key,
				Value:     value,
				Version:   version,
				Writer:    writer,
				UpdatedAt: time.Unix(0, updatedAtN),
			}

			if !remoteWins(local, remote) {
				continue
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
			return changed, fmt.Errorf("merge setting %q: %w", remote.Key, err)
		}

		changed++
	}

	err = tx.Commit()
	if err != nil {
		return changed, fmt.Errorf("commit merged settings: %w", err)
	}

	if changed > 0 {
		s.settingsGen.Add(1)
	}

	return changed, nil
}

// remoteWins reports whether remote beats local under last-writer-wins.
func remoteWins(local, remote Setting) bool {
	if remote.Version != local.Version {
		return remote.Version > local.Version
	}

	if !remote.UpdatedAt.Equal(local.UpdatedAt) {
		return remote.UpdatedAt.After(local.UpdatedAt)
	}

	return remote.Writer > local.Writer
}
