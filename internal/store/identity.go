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
// binds the row to the physical machine so a cloned database (VM image, dd
// copy) is detected and rotated instead of producing identity twins.
type Identity struct {
	ID          string
	Hostname    string
	Fingerprint string
	CreatedAt   time.Time

	// Rotated reports that this call regenerated the ID (fingerprint mismatch — clone detected).
	Rotated bool
}

// GetOrCreateIdentity returns the stored identity or creates one with a fresh
// UUID v7. A renamed machine updates the stored hostname, not the ID; a
// non-empty fingerprint enables clone detection (mismatch rotates the ID
// before the node joins). Empty fingerprint fails open.
//
// The identity table is a singleton by contract (P1-D): the read-or-insert runs
// in one IMMEDIATE transaction (see the DSN in Open) so a racing writer
// serializes behind us instead of slipping between the read and the INSERT.
func (s *Store) GetOrCreateIdentity(ctx context.Context, hostname, fingerprint string) (Identity, error) {
	ident, created, err := s.readOrCreateIdentity(ctx, hostname, fingerprint)
	if err != nil {
		return Identity{}, err
	}

	if created {
		return ident, nil
	}

	return s.resolveExistingIdentity(ctx, ident, hostname, fingerprint)
}

// readOrCreateIdentity returns the stored identity, inserting one only when the
// table is empty. created reports whether this call inserted the returned row;
// a loser of the insert race gets the winner's row back with created=false and
// adopts it like any pre-existing identity (P1-D).
func (s *Store) readOrCreateIdentity(ctx context.Context, hostname, fingerprint string) (Identity, bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return Identity{}, false, fmt.Errorf("begin identity tx: %w", err)
	}

	defer func() { _ = tx.Rollback() }()

	row, err := readIdentityRow(ctx, tx)
	switch {
	case err == nil:
		return row, false, nil
	case !errors.Is(err, sql.ErrNoRows):
		return Identity{}, false, fmt.Errorf("read identity: %w", err)
	}

	row, inserted, err := insertIdentity(ctx, tx, hostname, fingerprint)
	if err != nil {
		return Identity{}, false, err
	}

	err = tx.Commit()
	if err != nil {
		return Identity{}, false, fmt.Errorf("commit identity: %w", err)
	}

	return row, inserted, nil
}

// resolveExistingIdentity applies clone detection, fingerprint adoption and the
// hostname refresh to a row that already existed (read from disk or adopted after a lost race).
func (s *Store) resolveExistingIdentity(
	ctx context.Context, ident Identity, hostname, fingerprint string,
) (Identity, error) {
	ident, rotated, err := s.resolveFingerprint(ctx, ident, hostname, ident.Fingerprint, fingerprint, ident.ID)
	if err != nil {
		return Identity{}, err
	}

	if rotated {
		return ident, nil
	}

	return s.updateHostnameIfNeeded(ctx, ident, hostname)
}

// resolveFingerprint handles clone detection and fingerprint adoption; returns the (possibly rotated) identity and
// whether rotation happened.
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

// RotateIdentity force-regenerates the node id (runtime twin recovery), rebinding the single identity row to the
// current host.
func (s *Store) RotateIdentity(ctx context.Context, hostname, fingerprint string) (Identity, error) {
	return s.rotateIdentity(ctx, hostname, fingerprint)
}

func (s *Store) rotateIdentity(ctx context.Context, hostname, fingerprint string) (Identity, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return Identity{}, fmt.Errorf("begin rotate identity tx: %w", err)
	}

	defer func() { _ = tx.Rollback() }()

	_, err = readIdentityRow(ctx, tx)
	if errors.Is(err, sql.ErrNoRows) {
		row, _, insErr := insertIdentity(ctx, tx, hostname, fingerprint) // nothing to rotate — seed fresh
		if insErr != nil {
			return Identity{}, insErr
		}

		err = tx.Commit()
		if err != nil {
			return Identity{}, fmt.Errorf("commit seeded identity: %w", err)
		}

		return row, nil
	}

	if err != nil {
		return Identity{}, fmt.Errorf("read rotating identity: %w", err)
	}

	id, err := uuid.NewV7()
	if err != nil {
		return Identity{}, fmt.Errorf("generate rotated node id: %w", err)
	}

	now := time.Now()

	// Collapse legacy twins first: the UPDATE below rewrites the whole row
	// (the table is a singleton), and leaving a second row would let a later read resolve to the stale id.
	_, err = tx.ExecContext(ctx, `DELETE FROM identity WHERE rowid <> (SELECT MIN(rowid) FROM identity)`)
	if err != nil {
		return Identity{}, fmt.Errorf("dedupe identity before rotation: %w", err)
	}

	const upd = `UPDATE identity SET id = ?, hostname = ?, fingerprint = ?, created_at = ?`

	_, err = tx.ExecContext(ctx, upd, id.String(), hostname, fingerprint, now.UnixNano())
	if err != nil {
		return Identity{}, fmt.Errorf("rotate identity: %w", err)
	}

	err = tx.Commit()
	if err != nil {
		return Identity{}, fmt.Errorf("commit rotated identity: %w", err)
	}

	return Identity{
		ID:          id.String(),
		Hostname:    hostname,
		Fingerprint: fingerprint,
		CreatedAt:   now,
		Rotated:     false,
	}, nil
}

// queryRower is the subset of *sql.DB / *sql.Tx the identity reads need, so a read can run inside the same transaction
// as the guarded insert.
type queryRower interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// identityQuery reads the one identity row. ORDER BY rowid makes the read
// deterministic even on a legacy database that still holds twins: the oldest
// row is the original identity (P1-D); without ORDER BY SQLite may return any row.
const identityQuery = `SELECT id, hostname, fingerprint, created_at FROM identity ORDER BY rowid LIMIT 1`

// readIdentityRow returns the identity row, or sql.ErrNoRows (unwrapped, so callers can branch on it) when the table
// is empty.
func readIdentityRow(ctx context.Context, reader queryRower) (Identity, error) {
	var (
		ident     Identity
		createdAt int64
	)

	err := reader.QueryRowContext(ctx, identityQuery).
		Scan(&ident.ID, &ident.Hostname, &ident.Fingerprint, &createdAt)
	if err != nil {
		return Identity{}, err
	}

	ident.CreatedAt = time.Unix(0, createdAt)

	return ident, nil
}

// insertIdentityIfEmpty inserts a fresh identity row unless the table already
// holds one — the guard keeps the table a singleton across handles and
// processes (P1-D). The caller must hold the write lock (BeginTx), otherwise
// the NOT EXISTS check and the INSERT are not one atomic step.
const insertIdentityIfEmpty = `INSERT INTO identity (id, hostname, fingerprint, created_at)
SELECT ?, ?, ?, ? WHERE NOT EXISTS (SELECT 1 FROM identity)`

// insertIdentity runs the guarded insert on tx and returns the row actually
// stored — ours when the insert landed, the winner's when it did not.
func insertIdentity(ctx context.Context, tx *sql.Tx, hostname, fingerprint string) (Identity, bool, error) {
	id, err := uuid.NewV7()
	if err != nil {
		return Identity{}, false, fmt.Errorf("generate node id: %w", err)
	}

	now := time.Now()

	res, err := tx.ExecContext(ctx, insertIdentityIfEmpty, id.String(), hostname, fingerprint, now.UnixNano())
	if err != nil {
		return Identity{}, false, fmt.Errorf("insert identity: %w", err)
	}

	inserted, err := res.RowsAffected()
	if err != nil {
		return Identity{}, false, fmt.Errorf("identity insert result: %w", err)
	}

	row, err := readIdentityRow(ctx, tx)
	if err != nil {
		return Identity{}, false, fmt.Errorf("read identity after insert: %w", err)
	}

	return row, inserted == 1, nil
}

// repairIdentityTwins restores the singleton invariant on a database written by
// a pre-P1-D binary (or two processes sharing one file): the oldest row is the
// original identity; the extras are duplicates of a lost insert race and are deleted.
func repairIdentityTwins(ctx context.Context, db *sql.DB) error {
	res, err := db.ExecContext(
		ctx, `DELETE FROM identity WHERE rowid <> (SELECT MIN(rowid) FROM identity)`,
	)
	if err != nil {
		return fmt.Errorf("repair identity twins: %w", err)
	}

	removed, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("count repaired identity rows: %w", err)
	}

	if removed > 0 {
		slog.Warn("store: repaired identity twins: kept the oldest row", "removed", removed)
	}

	return nil
}

// updateHostnameIfNeeded refreshes the stored hostname after a machine rename;
// the current hostname comes from the row the caller already read, so this is one write at most.
func (s *Store) updateHostnameIfNeeded(ctx context.Context, ident Identity, hostname string) (Identity, error) {
	if ident.Hostname == hostname || hostname == "" {
		return ident, nil
	}

	const upd = `UPDATE identity SET hostname = ? WHERE id = ?`

	_, err := s.db.ExecContext(ctx, upd, hostname, ident.ID)
	if err != nil {
		return Identity{}, fmt.Errorf("update hostname: %w", err)
	}

	ident.Hostname = hostname

	return ident, nil
}
