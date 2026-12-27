package store

import (
	"context"
	"path/filepath"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestGetOrCreateIdentityConcurrentHandlesSingleRow is the P1-D regression: two
// Store handles on one database (two processes, or a process plus the console)
// each read an empty table and then insert. The guarded insert inside one
// IMMEDIATE transaction makes the losers adopt the winner's row, so the node
// keeps one identity instead of announcing a different id after each restart.
func TestGetOrCreateIdentityConcurrentHandlesSingleRow(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "node.db")

	const handles = 8

	stores := make([]*Store, 0, handles)

	for range handles {
		st, err := Open(ctx, path)
		require.NoError(t, err)

		t.Cleanup(func() { _ = st.Close(context.Background()) })

		stores = append(stores, st)
	}

	type result struct {
		id  string
		err error
	}

	results := make(chan result, handles)

	var (
		start sync.WaitGroup
		done  sync.WaitGroup
	)

	start.Add(1)

	for _, st := range stores {
		done.Go(func() {
			start.Wait()

			ident, err := st.GetOrCreateIdentity(ctx, "box", "fp")
			results <- result{id: ident.ID, err: err}
		})
	}

	start.Done()
	done.Wait()
	close(results)

	seen := make(map[string]struct{}, handles)

	for res := range results {
		require.NoError(t, res.err)

		seen[res.id] = struct{}{}
	}

	assert.Len(t, seen, 1, "every handle must converge on one id")

	var rows int

	require.NoError(t, stores[0].db.QueryRowContext(ctx, `SELECT COUNT(*) FROM identity`).Scan(&rows))
	assert.Equal(t, 1, rows, "the identity table must stay a singleton")
}

// TestIdentityReadsPickOldestTwin: even before repair or rotation, a read on a
// database that already holds twins must resolve to the oldest row (lowest
// rowid), not an arbitrary one — otherwise the node announces a different id
// after a restart.
func TestIdentityReadsPickOldestTwin(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)

	original, err := st.GetOrCreateIdentity(ctx, "box", "fp")
	require.NoError(t, err)

	_, err = st.db.ExecContext(ctx,
		`INSERT INTO identity (id, hostname, fingerprint, created_at) VALUES ('twin', 'box', 'fp', 1)`)
	require.NoError(t, err)

	got, err := readIdentityRow(ctx, st.db)
	require.NoError(t, err)
	assert.Equal(t, original.ID, got.ID, "the oldest row is the original identity")
}

// TestOpenRepairsIdentityTwins: a database written by a pre-P1-D binary can
// already hold two rows. Open must collapse them to the oldest one, so the node
// keeps the id it has been announcing instead of picking a row at random.
func TestOpenRepairsIdentityTwins(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "node.db")

	first, err := Open(ctx, path)
	require.NoError(t, err)

	original, err := first.GetOrCreateIdentity(ctx, "box", "fp")
	require.NoError(t, err)

	_, err = first.db.ExecContext(ctx,
		`INSERT INTO identity (id, hostname, fingerprint, created_at) VALUES ('twin', 'box', 'fp', 1)`)
	require.NoError(t, err)
	require.NoError(t, first.Close(ctx))

	reopened, err := Open(ctx, path)
	require.NoError(t, err)

	t.Cleanup(func() { _ = reopened.Close(context.Background()) })

	var rows int

	require.NoError(t, reopened.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM identity`).Scan(&rows))
	assert.Equal(t, 1, rows, "Open must collapse identity twins to the oldest row")

	ident, err := reopened.GetOrCreateIdentity(ctx, "box", "fp")
	require.NoError(t, err)
	assert.Equal(t, original.ID, ident.ID, "the original id survives the repair")
}

// TestRotateIdentityCollapsesTwins: rotation rewrites the whole (single) row.
// A twin arriving from a mixed-version writer must be deleted in the same
// transaction, or a later read could resolve to the stale id.
func TestRotateIdentityCollapsesTwins(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)

	original, err := st.GetOrCreateIdentity(ctx, "box", "fp")
	require.NoError(t, err)

	_, err = st.db.ExecContext(ctx,
		`INSERT INTO identity (id, hostname, fingerprint, created_at) VALUES ('twin', 'box', 'fp', 1)`)
	require.NoError(t, err)

	rotated, err := st.RotateIdentity(ctx, "box", "fp")
	require.NoError(t, err)
	assert.NotEqual(t, original.ID, rotated.ID)

	var rows int

	require.NoError(t, st.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM identity`).Scan(&rows))
	assert.Equal(t, 1, rows, "rotation must leave exactly one row")

	reloaded, err := st.GetOrCreateIdentity(ctx, "box", "fp")
	require.NoError(t, err)
	assert.Equal(t, rotated.ID, reloaded.ID)
}
