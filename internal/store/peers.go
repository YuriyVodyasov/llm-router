package store

import (
	"context"
	"fmt"
	"time"
)

// PeerSnapshot is one row of the peer-table startup cache. The live truth
// lives in membership; this is only a warm start after a restart.
type PeerSnapshot struct {
	ID        string
	Addr      string
	Gen       uint64
	StateJSON string // marshaled NodeStateInfo, empty when not yet synced
	LastSeen  time.Time
}

// ReplacePeers atomically rewrites the whole peer snapshot.
func (s *Store) ReplacePeers(ctx context.Context, snaps []PeerSnapshot) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin peers tx: %w", err)
	}

	defer func() { _ = tx.Rollback() }()

	_, err = tx.ExecContext(ctx, `DELETE FROM peers`)
	if err != nil {
		return fmt.Errorf("clear peers: %w", err)
	}

	const insert = `INSERT INTO peers (id, addr, gen, state_json, last_seen) VALUES (?, ?, ?, ?, ?)`

	stmt, err := tx.PrepareContext(ctx, insert)
	if err != nil {
		return fmt.Errorf("prepare peers insert: %w", err)
	}

	defer func() { _ = stmt.Close() }()

	for _, snap := range snaps {
		_, execErr := stmt.ExecContext(ctx,
			snap.ID, snap.Addr, snap.Gen, snap.StateJSON, snap.LastSeen.UnixNano())
		if execErr != nil {
			return fmt.Errorf("insert peer %s: %w", snap.ID, execErr)
		}
	}

	err = tx.Commit()
	if err != nil {
		return fmt.Errorf("commit peers: %w", err)
	}

	return nil
}

// LoadPeers returns the stored snapshot ordered by peer id.
func (s *Store) LoadPeers(ctx context.Context) ([]PeerSnapshot, error) {
	const q = `
SELECT id, addr, gen, state_json, last_seen FROM peers ORDER BY id
`

	rows, err := s.db.QueryContext(ctx, q)
	if err != nil {
		return nil, fmt.Errorf("query peers: %w", err)
	}

	defer rows.Close()

	var snaps []PeerSnapshot

	for rows.Next() {
		var (
			snap      PeerSnapshot
			lastSeenN int64
			stateJSON string
		)

		scanErr := rows.Scan(&snap.ID, &snap.Addr, &snap.Gen, &stateJSON, &lastSeenN)
		if scanErr != nil {
			return nil, fmt.Errorf("scan peer: %w", scanErr)
		}

		snap.StateJSON = stateJSON
		snap.LastSeen = time.Unix(0, lastSeenN)

		snaps = append(snaps, snap)
	}

	rowsErr := rows.Err()
	if rowsErr != nil {
		return nil, fmt.Errorf("iterate peers: %w", rowsErr)
	}

	return snaps, nil
}
