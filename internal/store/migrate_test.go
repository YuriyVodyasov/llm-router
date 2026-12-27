package store

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// schemaVersionOf reads PRAGMA user_version straight from the file, bypassing
// the Store handle — the gate is the whole point of the test.
func schemaVersionOf(t *testing.T, path string) int {
	t.Helper()

	raw, err := sql.Open("sqlite", path)
	require.NoError(t, err)

	defer func() { _ = raw.Close() }()

	var version int

	err = raw.QueryRowContext(context.Background(), "PRAGMA user_version").Scan(&version)
	require.NoError(t, err)

	return version
}

func TestMigrateSchemaRecordsVersion(t *testing.T) {
	path := filepath.Join(t.TempDir(), "node.db")

	st, err := Open(context.Background(), path)
	require.NoError(t, err)

	defer func() { _ = st.Close(context.Background()) }()

	assert.Equal(t, schemaVersion, schemaVersionOf(t, path), "fresh databases must record the schema version")
}

func TestMigrateSchemaMigratesLegacyDB(t *testing.T) {
	path := filepath.Join(t.TempDir(), "legacy.db")

	ctx := context.Background()

	// Build a phase-7-era DB: settings without the writer column and identity
	// without the fingerprint column.
	raw, err := sql.Open("sqlite", path)
	require.NoError(t, err)

	_, err = raw.ExecContext(ctx, `
CREATE TABLE settings (
	key        TEXT PRIMARY KEY,
	value      TEXT NOT NULL,
	version    INTEGER NOT NULL,
	updated_at INTEGER NOT NULL
);
INSERT INTO settings (key, value, version, updated_at) VALUES ('user_occupied', 'true', 4, 1700000000000000000);

CREATE TABLE identity (
	id         TEXT PRIMARY KEY,
	hostname   TEXT NOT NULL,
	created_at INTEGER NOT NULL
);
INSERT INTO identity (id, hostname, created_at) VALUES ('node-1', 'gpu-box', 1700000000000000000);
`)
	require.NoError(t, err)
	require.NoError(t, raw.Close())

	st, err := Open(ctx, path)
	require.NoError(t, err, "open must migrate the legacy schema")

	defer func() { _ = st.Close(ctx) }()

	assert.Equal(t, schemaVersion, schemaVersionOf(t, path), "migrated databases must record the schema version")

	// Pre-migration rows must survive and the new columns default empty.
	setting, found, err := st.GetSetting(ctx, "user_occupied")
	require.NoError(t, err)
	require.True(t, found)
	assert.Equal(t, "true", setting.Value)
	assert.Empty(t, setting.Writer)

	ident, err := st.GetOrCreateIdentity(ctx, "gpu-box", "")
	require.NoError(t, err)
	assert.Equal(t, "node-1", ident.ID, "the stored identity row must survive the migration")
	assert.Empty(t, ident.Fingerprint)
}

func TestMigrateSchemaSkipsWhenCurrent(t *testing.T) {
	path := filepath.Join(t.TempDir(), "node.db")

	ctx := context.Background()

	first, err := Open(ctx, path)
	require.NoError(t, err)

	require.NoError(t, first.Close(ctx))

	// A second open hits the version gate: no columns re-added, version kept.
	second, err := Open(ctx, path)
	require.NoError(t, err)

	defer func() { _ = second.Close(ctx) }()

	assert.Equal(t, schemaVersion, schemaVersionOf(t, path))
}
