package store

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
)

// schemaVersion is the current schema generation, recorded in
// PRAGMA user_version. Bump it whenever the schema constant or the additive
// column migrations below change; a re-open with user_version >= schemaVersion
// skips the column-adds entirely (they are no-ops on a converged database).
const schemaVersion = 1

// migrateSchema applies the additive column migrations for pre-existing
// databases and records the schema version. It is idempotent: a database at
// the current version is skipped, and a missing column is added exactly once.
//
// The schema constant already carries every column for fresh databases;
// pre-existing databases (created before the writer/fingerprint columns
// landed) get them here. To add a new migration: bump schemaVersion and add
// one more ensureColumn call — do not edit the gate.
func migrateSchema(ctx context.Context, db *sql.DB) error {
	var version int

	err := db.QueryRowContext(ctx, "PRAGMA user_version").Scan(&version)
	if err != nil {
		return fmt.Errorf("read schema version: %w", err)
	}

	if version >= schemaVersion {
		return nil
	}

	err = ensureColumn(ctx, db, "settings", "writer",
		`ALTER TABLE settings ADD COLUMN writer TEXT NOT NULL DEFAULT ''`)
	if err != nil {
		return fmt.Errorf("migrate settings.writer: %w", err)
	}

	err = ensureColumn(ctx, db, "identity", "fingerprint",
		`ALTER TABLE identity ADD COLUMN fingerprint TEXT NOT NULL DEFAULT ''`)
	if err != nil {
		return fmt.Errorf("migrate identity.fingerprint: %w", err)
	}

	_, err = db.ExecContext(ctx, fmt.Sprintf("PRAGMA user_version = %d", schemaVersion))
	if err != nil {
		return fmt.Errorf("set schema version: %w", err)
	}

	return nil
}

// ensureColumn adds column to table when it is missing (idempotent). The
// table name is interpolated into a PRAGMA, so it must be a package-owned
// constant — never user input. The alter statement is a full, trusted
// ALTER TABLE from this package's call sites.
func ensureColumn(ctx context.Context, db *sql.DB, table, column, alterSQL string) error {
	rows, err := db.QueryContext(ctx, fmt.Sprintf("PRAGMA table_info(%s)", table))
	if err != nil {
		return fmt.Errorf("list %s columns: %w", table, err)
	}

	defer func() { _ = rows.Close() }()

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
			return fmt.Errorf("scan %s columns: %w", table, err)
		}

		if name == column {
			return nil
		}
	}

	err = rows.Err()
	if err != nil {
		return fmt.Errorf("iterate %s columns: %w", table, err)
	}

	_, err = db.ExecContext(ctx, alterSQL)
	if err != nil {
		return fmt.Errorf("add %s column: %w", column, err)
	}

	slog.Info("store: migrated table", "table", table, "column", column)

	return nil
}
