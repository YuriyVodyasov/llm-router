package store

import (
	"context"
	"fmt"
	"time"
)

const (
	// maxEvents bounds the routing-history table: a prune keeps only the newest maxEvents rows so the log cannot grow
	// unbounded on a long-lived node.
	maxEvents = 5000

	// insertStmt is the per-row routing-history insert; the store keeps the table single-writer (MaxOpenConns=1), so all
	// writes share one transaction.
	insertStmt = `INSERT INTO events (ts, action, reason, model, target) VALUES (?, ?, ?, ?, ?)`

	// pruneStmt drops everything older than the newest maxEvents in one statement: ids are AUTOINCREMENT (monotone) and
	// the table always holds a suffix of the id sequence, so "keep the newest maxEvents" is a single range delete —
	// O(deleted) through the primary key, not an O(maxEvents) index scan.
	pruneStmt = `DELETE FROM events WHERE id <= (SELECT MAX(id) FROM events) - ?`
)

// RouteEvent is one recorded routing decision. It is written on the node where the request arrived and read back for
// the console's history view; it is not replicated to peers.
type RouteEvent struct {
	ID     int64     `json:"id"`
	Time   time.Time `json:"time"`
	Action string    `json:"action"` // "local" | "remote" | "reject"
	Reason string    `json:"reason"`
	Model  string    `json:"model"`
	Target string    `json:"target"` // peer id for "remote", "local" otherwise
}

// AppendEvent records one routing decision, pruning the oldest rows beyond maxEvents to keep the table bounded. It is
// a thin wrapper over the batched path; prefer AppendAndPruneBatch on the hot path.
func (s *Store) AppendEvent(ctx context.Context, e RouteEvent) error {
	return s.insertAndPrune(ctx, []RouteEvent{e})
}

// AppendAndPruneBatch records a batch of routing decisions and prunes the table once, all in a single transaction.
// Batching amortizes the prune and bounds the per-batch commit cost, off the request hot path (the async logger calls
// this, not AppendEvent).
func (s *Store) AppendAndPruneBatch(ctx context.Context, events []RouteEvent) error {
	if len(events) == 0 {
		return nil
	}

	return s.insertAndPrune(ctx, events)
}

func (s *Store) insertAndPrune(ctx context.Context, events []RouteEvent) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin events tx: %w", err)
	}

	defer func() { _ = tx.Rollback() }()

	stmt, err := tx.PrepareContext(ctx, insertStmt)
	if err != nil {
		return fmt.Errorf("prepare events insert: %w", err)
	}

	defer func() { _ = stmt.Close() }()

	for _, e := range events {
		_, err := stmt.ExecContext(ctx,
			e.Time.UnixMilli(), e.Action, e.Reason, e.Model, e.Target,
		)
		if err != nil {
			return fmt.Errorf("append event: %w", err)
		}
	}

	_, err = tx.ExecContext(ctx, pruneStmt, maxEvents)
	if err != nil {
		return fmt.Errorf("prune events: %w", err)
	}

	return tx.Commit()
}

// Events returns the most recent routing decisions, newest first, capped at limit. A limit <= 0 yields an empty
// result, not an error: a negative limit would otherwise make the make-cap below panic, and SQLite treats LIMIT -1 as
// "no limit" rather than "empty".
func (s *Store) Events(ctx context.Context, limit int) ([]RouteEvent, error) {
	if limit <= 0 {
		return []RouteEvent{}, nil
	}

	rows, err := s.db.QueryContext(ctx,
		`SELECT id, ts, action, reason, model, target
		 FROM events ORDER BY id DESC LIMIT ?`,
		limit,
	)
	if err != nil {
		return nil, fmt.Errorf("list events: %w", err)
	}

	defer func() { _ = rows.Close() }()

	out := make([]RouteEvent, 0, limit)

	for rows.Next() {
		var event RouteEvent

		var tsMillis int64

		err = rows.Scan(&event.ID, &tsMillis, &event.Action, &event.Reason, &event.Model, &event.Target)
		if err != nil {
			return nil, fmt.Errorf("scan event: %w", err)
		}

		event.Time = time.UnixMilli(tsMillis)
		out = append(out, event)
	}

	err = rows.Err()
	if err != nil {
		return nil, fmt.Errorf("iterate events: %w", err)
	}

	return out, nil
}
