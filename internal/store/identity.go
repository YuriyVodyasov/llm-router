package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
)

// Identity is the node's persistent identity: the ID is generated once and
// survives restarts; hostname tracks the current machine name. Fingerprint
// binds the row to the physical machine so a cloned database is detected.
type Identity struct {
	ID          string
	Hostname    string
	Fingerprint string
	CreatedAt   time.Time

	// Rotated is set when this call regenerated the ID (clone detected).
	Rotated bool
}

// GetOrCreateIdentity returns the stored identity or creates a fresh UUID v7.
// A non-empty fingerprint enables clone detection: a mismatch rotates the ID
// before the node joins. Empty fingerprint fails open (runtime twin detection
// still applies).
func (s *Store) GetOrCreateIdentity(ctx context.Context, hostname, fingerprint string) (Identity, error) {
	storedFP, createdAtN, err := s.readIdentity(ctx)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return s.createIdentity(ctx, hostname, fingerprint)
	case err != nil:
		return Identity{}, err
	}

	id, err := s.readIdentityID(ctx)
	if err != nil {
		return Identity{}, err
	}

	ident := Identity{
		ID:          id,
		Hostname:    "",
		Fingerprint: storedFP,
		CreatedAt:   time.Unix(0, createdAtN),
		Rotated:     false,
	}

	ident, rotated, err := s.resolveFingerprint(ctx, ident, hostname, storedFP, fingerprint, id)
	if err != nil {
		return Identity{}, err
	}

	if rotated {
		return ident, nil
	}

	return s.updateHostnameIfNeeded(ctx, ident, hostname)
}

// resolveFingerprint handles clone detection and fingerprint adoption; it
// returns the possibly-rotated identity and whether rotation happened.
func (s *Store) resolveFingerprint(
	ctx context.Context,
	ident Identity,
	hostname, storedFP, fingerprint, originalID string,
) (Identity, bool, error) {
	if storedFP != "" && fingerprint != "" && storedFP != fingerprint {
		rotated, rotErr := s.rotateIdentity(ctx, hostname, fingerprint)
		if rotErr != nil {
			return Identity{}, false, rotErr
		}

		slog.Warn("store: CLONE DETECTED at boot",
			"previous_identity", originalID,
			"rotated_to", rotated.ID,
		)

		rotated.Rotated = true

		return rotated, true, nil
	}

	if storedFP == "" && fingerprint != "" {
		_, updErr := s.db.ExecContext(
			ctx, `UPDATE identity SET fingerprint = ? WHERE id = ?`, fingerprint, ident.ID,
		)
		if updErr != nil {
			return Identity{}, false, fmt.Errorf("adopt fingerprint: %w", updErr)
		}

		ident.Fingerprint = fingerprint
	}

	return ident, false, nil
}

// RotateIdentity force-regenerates the node id (runtime twin recovery),
// rebinding the single identity row to the current host.
func (s *Store) RotateIdentity(ctx context.Context, hostname, fingerprint string) (Identity, error) {
	return s.rotateIdentity(ctx, hostname, fingerprint)
}

func (s *Store) rotateIdentity(ctx context.Context, hostname, fingerprint string) (Identity, error) {
	var rowCount int

	err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM identity`).Scan(&rowCount)
	if err != nil {
		return Identity{}, fmt.Errorf("count identity rows: %w", err)
	}

	if rowCount == 0 {
		return s.createIdentity(ctx, hostname, fingerprint) // nothing to rotate — seed fresh
	}

	id, err := uuid.NewV7()
	if err != nil {
		return Identity{}, fmt.Errorf("generate rotated node id: %w", err)
	}

	prevID, err := s.readIdentityID(ctx)
	if err != nil {
		return Identity{}, fmt.Errorf("read rotating identity: %w", err)
	}

	now := time.Now()

	const upd = `UPDATE identity SET id = ?, hostname = ?, fingerprint = ?, ` +
		`created_at = ? WHERE id = ?`

	_, err = s.db.ExecContext(ctx, upd, id.String(), hostname, fingerprint, now.UnixNano(), prevID)
	if err != nil {
		return Identity{}, fmt.Errorf("rotate identity: %w", err)
	}

	return Identity{
		ID:          id.String(),
		Hostname:    hostname,
		Fingerprint: fingerprint,
		CreatedAt:   now,
		Rotated:     false,
	}, nil
}

func (s *Store) readIdentityID(ctx context.Context) (string, error) {
	const q = `SELECT id FROM identity LIMIT 1`

	var id string

	err := s.db.QueryRowContext(ctx, q).Scan(&id)
	if err != nil {
		return "", fmt.Errorf("read identity id: %w", err)
	}

	return id, nil
}

// readIdentity returns (fingerprint, created_at).
func (s *Store) readIdentity(ctx context.Context) (string, int64, error) {
	const identityQuery = `SELECT fingerprint, created_at FROM identity LIMIT 1`

	var (
		fingerprint string
		createdAtN  int64
	)

	err := s.db.QueryRowContext(ctx, identityQuery).Scan(&fingerprint, &createdAtN)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return "", 0, err
		}

		return "", 0, fmt.Errorf("read identity: %w", err)
	}

	return fingerprint, createdAtN, nil
}

func (s *Store) createIdentity(ctx context.Context, hostname, fingerprint string) (Identity, error) {
	id, err := uuid.NewV7()
	if err != nil {
		return Identity{}, fmt.Errorf("generate node id: %w", err)
	}

	now := time.Now()

	const insertIdentityQuery = `INSERT INTO identity (id, hostname, fingerprint, created_at) VALUES (?, ?, ?, ?)`

	_, err = s.db.ExecContext(ctx, insertIdentityQuery, id.String(), hostname, fingerprint, now.UnixNano())
	if err != nil {
		return Identity{}, fmt.Errorf("insert identity: %w", err)
	}

	return Identity{
		ID:          id.String(),
		Hostname:    hostname,
		Fingerprint: fingerprint,
		CreatedAt:   now,
		Rotated:     false,
	}, nil
}

func (s *Store) updateHostnameIfNeeded(ctx context.Context, ident Identity, hostname string) (Identity, error) {
	const q = `SELECT hostname FROM identity WHERE id = ?`

	var current string

	err := s.db.QueryRowContext(ctx, q, ident.ID).Scan(&current)
	if err != nil {
		return Identity{}, fmt.Errorf("read hostname: %w", err)
	}

	if current == hostname || hostname == "" {
		ident.Hostname = current

		return ident, nil
	}

	const upd = `UPDATE identity SET hostname = ? WHERE id = ?`

	_, err = s.db.ExecContext(ctx, upd, hostname, ident.ID)
	if err != nil {
		return Identity{}, fmt.Errorf("update hostname: %w", err)
	}

	ident.Hostname = hostname

	return ident, nil
}

// migrateIdentityFingerprint adds the fingerprint column to pre-existing
// identity tables; fresh databases get it from the schema constant.
func migrateIdentityFingerprint(ctx context.Context, db *sql.DB) error {
	rows, err := db.QueryContext(ctx, `PRAGMA table_info(identity)`)
	if err != nil {
		return fmt.Errorf("list identity columns: %w", err)
	}

	defer rows.Close()

	hasFingerprint := false

	for rows.Next() {
		var (
			cid       int
			name      string
			ctype     string
			notNull   int
			dfltValue any
			pk        int
		)

		scanErr := rows.Scan(&cid, &name, &ctype, &notNull, &dfltValue, &pk)
		if scanErr != nil {
			return fmt.Errorf("scan identity columns: %w", scanErr)
		}

		if name == "fingerprint" {
			hasFingerprint = true
		}
	}

	err = rows.Err()
	if err != nil {
		return fmt.Errorf("iterate identity columns: %w", err)
	}

	if hasFingerprint {
		return nil
	}

	_, err = db.ExecContext(ctx, `ALTER TABLE identity ADD COLUMN fingerprint TEXT NOT NULL DEFAULT ''`)
	if err != nil {
		return fmt.Errorf("add fingerprint column: %w", err)
	}

	slog.Info("store: migrated identity table: added fingerprint column")

	return nil
}
