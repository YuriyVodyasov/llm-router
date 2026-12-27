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
			name:        "later stamp wins even with a much lower version",
			local:       Setting{Key: "k", Value: "local", Version: 100, Writer: "a", UpdatedAt: ts},
			remote:      Setting{Key: "k", Value: "remote", Version: 1, Writer: "b", UpdatedAt: newerTS},
			wantChanged: true,
			wantValue:   "remote",
		},
		{
			name:        "older stamp loses even with a much higher version",
			local:       Setting{Key: "k", Value: "local", Version: 1, Writer: "a", UpdatedAt: newerTS},
			remote:      Setting{Key: "k", Value: "remote", Version: 100, Writer: "z", UpdatedAt: ts},
			wantChanged: false,
			wantValue:   "local",
		},
		{
			name:        "stamp tie breaks by higher version",
			local:       Setting{Key: "k", Value: "local", Version: 2, Writer: "a", UpdatedAt: ts},
			remote:      Setting{Key: "k", Value: "remote", Version: 3, Writer: "a", UpdatedAt: ts},
			wantChanged: true,
			wantValue:   "remote",
		},
		{
			name:        "lower version on a stamp tie loses",
			local:       Setting{Key: "k", Value: "local", Version: 4, Writer: "a", UpdatedAt: ts},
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
			name:        "full tie with different values breaks by greater value",
			local:       Setting{Key: "k", Value: "alpha", Version: 3, Writer: "node-a", UpdatedAt: ts},
			remote:      Setting{Key: "k", Value: "beta", Version: 3, Writer: "node-a", UpdatedAt: ts},
			wantChanged: true,
			wantValue:   "beta",
		},
		{
			name:        "full tie with smaller value loses",
			local:       Setting{Key: "k", Value: "beta", Version: 3, Writer: "node-a", UpdatedAt: ts},
			remote:      Setting{Key: "k", Value: "alpha", Version: 3, Writer: "node-a", UpdatedAt: ts},
			wantChanged: false,
			wantValue:   "beta",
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

// TestMergeRemoteSettingConvergesOnExactMetadataTie is the P1-C regression:
// two replicas holding identical (Version, UpdatedAt, Writer) but different
// values used to reject each other's merge forever, because no metadata key
// could ever change. The value tiebreak makes the order total, so both sides
// pick the same row and the cluster converges instead of diverging forever.
func TestMergeRemoteSettingConvergesOnExactMetadataTie(t *testing.T) {
	ctx := context.Background()
	ts := time.Unix(0, 1700000000000000000)

	metadata := Setting{Key: "user_occupied", Version: 3, Writer: "node-a", UpdatedAt: ts}

	left := openTestStore(t)
	right := openTestStore(t)

	leftRow := metadata
	leftRow.Value = "alpha"

	rightRow := metadata
	rightRow.Value = "beta"

	_, err := left.MergeRemoteSetting(ctx, leftRow)
	require.NoError(t, err)

	_, err = right.MergeRemoteSetting(ctx, rightRow)
	require.NoError(t, err)

	// Exchange state in both directions, like one sync tick.
	leftChanged, err := left.MergeRemoteSetting(ctx, rightRow)
	require.NoError(t, err)

	rightChanged, err := right.MergeRemoteSetting(ctx, leftRow)
	require.NoError(t, err)

	assert.True(t, leftChanged, "the greater value must win on the left replica")
	assert.False(t, rightChanged, "the losing side must keep its row and report no change")

	leftGot, found, err := left.GetSetting(ctx, metadata.Key)
	require.NoError(t, err)
	require.True(t, found)

	rightGot, found, err := right.GetSetting(ctx, metadata.Key)
	require.NoError(t, err)
	require.True(t, found)

	assert.Equal(t, leftGot, rightGot, "both replicas must converge on identical content and metadata")
	assert.Equal(t, "beta", leftGot.Value, "the lexicographically greater value wins")

	// A second round is a no-op on both sides: the tiebreak is stable, so
	// convergence does not ping-pong.
	leftChanged, err = left.MergeRemoteSetting(ctx, rightGot)
	require.NoError(t, err)
	assert.False(t, leftChanged)

	rightChanged, err = right.MergeRemoteSetting(ctx, leftGot)
	require.NoError(t, err)
	assert.False(t, rightChanged)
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

	// The migrated table accepts new-style merges: a later stamp wins.
	changed, err := st.MergeRemoteSetting(ctx,
		Setting{Key: "user_occupied", Value: "false", Version: 9, Writer: "node-b",
			UpdatedAt: time.Unix(0, 1700000000000000001)})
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

// TestMergeRemoteSettingsReturnsZeroOnError: the changed count is only
// meaningful on success — a rollback discards every row the loop wrote, so an
// error must report 0, never the partial count.
func TestMergeRemoteSettingsReturnsZeroOnError(t *testing.T) {
	st := openTestStore(t)

	canceled, cancel := context.WithCancel(context.Background())
	cancel()

	changed, err := st.MergeRemoteSettings(canceled, []Setting{
		{Key: "k1", Value: "v1", Version: 1, Writer: "node-b", UpdatedAt: time.Unix(0, 1)},
		{Key: "k2", Value: "v2", Version: 1, Writer: "node-b", UpdatedAt: time.Unix(0, 2)},
	})
	require.Error(t, err)
	assert.Equal(t, 0, changed, "a rolled-back merge must report 0 changes, not the partial count")
}

// TestMergeRemoteSettingEmptyKeySkipped is the P2-N regression: the single
// path must skip a setting with an empty key exactly like the batch path —
// before the fix, MergeRemoteSetting inserted a row with no key, findable by
// nothing and deletable by nothing.
func TestMergeRemoteSettingEmptyKeySkipped(t *testing.T) {
	st := openTestStore(t)

	ctx := context.Background()

	remote := Setting{Key: "", Value: "v", Version: 1, Writer: "node-b", UpdatedAt: time.Unix(0, 1)}

	changed, err := st.MergeRemoteSetting(ctx, remote)
	require.NoError(t, err)
	assert.False(t, changed, "an empty-key merge must not report a change")

	_, found, err := st.GetSetting(ctx, "")
	require.NoError(t, err)
	assert.False(t, found, "an empty-key row must never be inserted")

	// The batch path on the same data must agree.
	changedBatch, err := st.MergeRemoteSettings(ctx, []Setting{remote})
	require.NoError(t, err)
	assert.Equal(t, 0, changedBatch, "the batch path must skip the same input silently")
}
