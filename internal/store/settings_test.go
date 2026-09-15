package store

import (
	"context"
	"database/sql"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// mergeCaseFixtures: ts is a fixed timestamp so tie cases are exact; newerTS
// is one second later.
func TestMergeRemoteSettingLWW(t *testing.T) {
	ts := time.Unix(0, 1700000000000000000)
	newerTS := ts.Add(time.Second)

	cases := []struct {
		name        string
		local       Setting
		remote      Setting
		wantChanged bool
		wantValue   string // expected stored value after the merge
	}{
		{
			name:        "higher version wins even with older timestamp",
			local:       Setting{Key: "k", Value: "local", Version: 2, Writer: "a", UpdatedAt: newerTS},
			remote:      Setting{Key: "k", Value: "remote", Version: 3, Writer: "b", UpdatedAt: ts},
			wantChanged: true,
			wantValue:   "remote",
		},
		{
			name:        "lower version loses even with newer timestamp",
			local:       Setting{Key: "k", Value: "local", Version: 5, Writer: "a", UpdatedAt: ts},
			remote:      Setting{Key: "k", Value: "remote", Version: 4, Writer: "z", UpdatedAt: newerTS},
			wantChanged: false,
			wantValue:   "local",
		},
		{
			name:        "version tie breaks by newer timestamp",
			local:       Setting{Key: "k", Value: "local", Version: 3, Writer: "a", UpdatedAt: ts},
			remote:      Setting{Key: "k", Value: "remote", Version: 3, Writer: "a", UpdatedAt: newerTS},
			wantChanged: true,
			wantValue:   "remote",
		},
		{
			name:        "older timestamp on version tie loses",
			local:       Setting{Key: "k", Value: "local", Version: 3, Writer: "a", UpdatedAt: newerTS},
			remote:      Setting{Key: "k", Value: "remote", Version: 3, Writer: "z", UpdatedAt: ts},
			wantChanged: false,
			wantValue:   "local",
		},
		{
			name:        "full tie breaks by lexicographically greater writer",
			local:       Setting{Key: "k", Value: "local", Version: 3, Writer: "node-a", UpdatedAt: ts},
			remote:      Setting{Key: "k", Value: "remote", Version: 3, Writer: "node-b", UpdatedAt: ts},
			wantChanged: true,
			wantValue:   "remote",
		},
		{
			name:        "identical rows converge without change",
			local:       Setting{Key: "k", Value: "same", Version: 3, Writer: "node-a", UpdatedAt: ts},
			remote:      Setting{Key: "k", Value: "same", Version: 3, Writer: "node-a", UpdatedAt: ts},
			wantChanged: false,
			wantValue:   "same",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			st := openTestStore(t)

			ctx := context.Background()

			// Seed the local row verbatim (absent keys always apply).
			_, err := st.MergeRemoteSetting(ctx, tc.local)
			require.NoError(t, err)

			changed, err := st.MergeRemoteSetting(ctx, tc.remote)
			require.NoError(t, err)
			assert.Equal(t, tc.wantChanged, changed)

			got, found, err := st.GetSetting(ctx, tc.local.Key)
			require.NoError(t, err)
			require.True(t, found)
			assert.Equal(t, tc.wantValue, got.Value)

			if tc.wantChanged {
				assert.Equal(t, tc.remote.Version, got.Version, "winner must be stored verbatim")
				assert.Equal(t, tc.remote.Writer, got.Writer, "winner must be stored verbatim")
			}
		})
	}
}

func TestMergeRemoteSettingAbsentKeyApplies(t *testing.T) {
	st := openTestStore(t)

	ctx := context.Background()

	remote := Setting{Key: "user_occupied", Value: "true", Version: 9, Writer: "node-b", UpdatedAt: time.Unix(0, 42)}

	changed, err := st.MergeRemoteSetting(ctx, remote)
	require.NoError(t, err)
	assert.True(t, changed)

	got, found, err := st.GetSetting(ctx, "user_occupied")
	require.NoError(t, err)
	require.True(t, found)
	assert.Equal(t, remote.Value, got.Value)
	assert.Equal(t, uint64(9), got.Version, "merged row is stored verbatim, no local bump")
	assert.Equal(t, "node-b", got.Writer)
	assert.Equal(t, int64(42), got.UpdatedAt.UnixNano())

	// A later local write continues from the merged version.
	put, err := st.PutSetting(ctx, "user_occupied", "false", "self")
	require.NoError(t, err)
	assert.Equal(t, uint64(10), put.Version, "local writes resume from the merged version")
}

func TestMigrateSettingsWriterLegacyDB(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "legacy.db")

	ctx := context.Background()

	// Build a phase-7-era DB: settings without the writer column.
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
`)
	require.NoError(t, err)
	require.NoError(t, raw.Close())

	st, err := Open(ctx, path)
	require.NoError(t, err, "open must migrate the legacy schema")

	defer func() { _ = st.Close(ctx) }()

	got, found, err := st.GetSetting(ctx, "user_occupied")
	require.NoError(t, err)
	require.True(t, found, "pre-migration rows must survive")
	assert.Equal(t, "true", got.Value)
	assert.Equal(t, uint64(4), got.Version)
	assert.Empty(t, got.Writer, "legacy rows default to an empty writer")

	// The migrated table accepts new-style merges.
	changed, err := st.MergeRemoteSetting(ctx,
		Setting{Key: "user_occupied", Value: "false", Version: 9, Writer: "node-b", UpdatedAt: time.Unix(1, 0)})
	require.NoError(t, err)
	assert.True(t, changed)
}

// TestSettingsGenTracksMutations: the announcement snapshot cache keys on
// SettingsGen, so it must bump on every applied write and stay put on a
// no-op (converged) merge — otherwise gossip invalidates a converged table
// on every tick, the very cost A1 removes.
func TestSettingsGenTracksMutations(t *testing.T) {
	st := openTestStore(t)

	ctx := context.Background()

	assert.EqualValues(t, 0, st.SettingsGen())

	_, err := st.PutSetting(ctx, "k1", "v1", "self")
	require.NoError(t, err)
	assert.EqualValues(t, 1, st.SettingsGen(), "a local write must bump the generation")

	remote := Setting{Key: "k2", Value: "v2", Version: 2, Writer: "node-b", UpdatedAt: time.Unix(0, 42)}

	changed, err := st.MergeRemoteSettings(ctx, []Setting{remote})
	require.NoError(t, err)
	assert.Equal(t, 1, changed)
	assert.EqualValues(t, 2, st.SettingsGen(), "an applied remote merge must bump the generation")

	// Identical re-merge (already-converged peer) changes no row: the cache
	// must stay valid, or every gossip tick would rebuild for nothing.
	changed, err = st.MergeRemoteSettings(ctx, []Setting{remote})
	require.NoError(t, err)
	assert.Equal(t, 0, changed)
	assert.EqualValues(t, 2, st.SettingsGen(), "a no-op merge must not bump the generation")
}

// TestPutSettingConcurrentVersionsAtomic: concurrent writers on the same key
// must get distinct, contiguous versions — the old read→bump→upsert sequence
// lost an update whenever MaxOpenConns>1 (the A5 repro: both writers bumped
// off the same read and stored the same version). The in-statement increment
// serializes on the SQLite write lock, so N writers end with exactly 1..N.
func TestPutSettingConcurrentVersionsAtomic(t *testing.T) {
	st := openTestStore(t)

	// Remove the MaxOpenConns=1 crutch that used to mask the race.
	st.db.SetMaxOpenConns(2)

	const writers = 16

	type result struct {
		version uint64
		err     error
	}

	results := make(chan result, writers)

	var wg sync.WaitGroup

	for range writers {
		wg.Go(func() {
			put, err := st.PutSetting(context.Background(), "k", "v", "writer")
			results <- result{version: put.Version, err: err}
		})
	}

	wg.Wait()
	close(results)

	versions := make([]uint64, 0, writers)

	for res := range results {
		require.NoError(t, res.err)
		versions = append(versions, res.version)
	}

	slices.Sort(versions)

	for i, v := range versions {
		assert.Equal(t, uint64(i+1), v, "versions must be distinct and contiguous 1..N (no lost update)")
	}
}
