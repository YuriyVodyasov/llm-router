package store

import (
	"context"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// frozenClock pins the store's wall clock so stamp arithmetic in a test does
// not race the real world.
func frozenClock(st *Store, at time.Time) {
	st.now = func() time.Time { return at }
}

// TestPutSettingStampsStrictlyMonotonic is the P1-B mechanism regression: two
// writes in the same wall-clock nanosecond (a frozen clock here) must still get
// distinct, increasing stamps, otherwise "last writer wins" cannot order them.
func TestPutSettingStampsStrictlyMonotonic(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()

	at := time.Unix(0, 1700000000000000000)
	frozenClock(st, at)

	var prev int64

	for i := range 5 {
		row, err := st.PutSetting(ctx, "k", strconv.Itoa(i), "self")
		require.NoError(t, err)

		stamp := row.UpdatedAt.UnixNano()
		require.Greater(t, stamp, prev, "write %d must stamp above the previous one", i)
		assert.GreaterOrEqual(t, stamp, at.UnixNano(), "a stamp never trails the wall clock")

		prev = stamp
	}
}

// TestMergeObservesPeerStampSoLocalWriteSupersedesIt covers HLC causality: a
// node whose wall clock lags the peer still wins after it has merged the
// peer's row, because the merge advanced the local clock past that stamp.
func TestMergeObservesPeerStampSoLocalWriteSupersedesIt(t *testing.T) {
	at := time.Unix(0, 1700000000000000000)
	peer := Setting{
		Key:       "user_occupied",
		Value:     "true",
		Version:   1,
		Writer:    "peer",
		UpdatedAt: at.Add(30 * time.Second), // ahead of the local clock
	}

	merges := []struct {
		name  string
		batch bool
	}{
		{name: "single", batch: false},
		{name: "batch", batch: true},
	}

	for _, tc := range merges {
		t.Run(tc.name, func(t *testing.T) {
			st := openTestStore(t)

			ctx := context.Background()

			frozenClock(st, at)

			var mergeErr error

			if tc.batch {
				_, mergeErr = st.MergeRemoteSettings(ctx, []Setting{peer})
			} else {
				_, mergeErr = st.MergeRemoteSetting(ctx, peer)
			}

			require.NoError(t, mergeErr)

			row, err := st.PutSetting(ctx, peer.Key, "false", "self")
			require.NoError(t, err)

			assert.Greater(t, row.UpdatedAt.UnixNano(), peer.UpdatedAt.UnixNano(),
				"a write issued after observing a peer stamp must sort after it, even with a lagging clock")
		})
	}
}

// TestChattyNodeDoesNotRejectLaterQuietWrite is the direct P1-B regression: a
// node that rewrote a key 100 times must not reject a single, later write from
// a quiet node just because its own version counter is higher. Ordering by the
// HLC stamp makes the later write win, which is what last-writer-wins means.
func TestChattyNodeDoesNotRejectLaterQuietWrite(t *testing.T) {
	ctx := context.Background()

	at := time.Unix(0, 1700000000000000000)

	chatty := openTestStore(t)
	frozenClock(chatty, at)

	for i := range 100 {
		_, err := chatty.PutSetting(ctx, "user_occupied", strconv.Itoa(i), "node-a")
		require.NoError(t, err)
	}

	quiet := openTestStore(t)
	frozenClock(quiet, at.Add(time.Second)) // writes later, with a lower version

	quietRow, err := quiet.PutSetting(ctx, "user_occupied", "true", "node-b")
	require.NoError(t, err)
	require.Equal(t, uint64(1), quietRow.Version, "the quiet node wrote the key exactly once")

	changed, err := chatty.MergeRemoteSetting(ctx, quietRow)
	require.NoError(t, err)
	assert.True(t, changed, "the later write must win over version 100")

	row, found, err := chatty.GetSetting(ctx, "user_occupied")
	require.NoError(t, err)
	require.True(t, found)
	assert.Equal(t, "true", row.Value)
	assert.Equal(t, uint64(1), row.Version)

	// The chatty node now holds the quiet node's row verbatim: merging it back
	// is a no-op, so the cluster converges instead of ping-ponging.
	changed, err = quiet.MergeRemoteSetting(ctx, row)
	require.NoError(t, err)
	assert.False(t, changed, "both replicas already hold the winning row")
}

// TestMergeClampsFarFuturePeerStamp: one wildly skewed (or hostile) peer stamp
// must not drag our clock — and therefore every future write of ours — into the
// far future. Only that key stays un-winnable until real time passes its stamp.
func TestMergeClampsFarFuturePeerStamp(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()

	at := time.Unix(0, 1700000000000000000)
	frozenClock(st, at)

	_, err := st.MergeRemoteSetting(ctx, Setting{
		Key:       "k",
		Value:     "poison",
		Version:   1,
		Writer:    "peer",
		UpdatedAt: at.Add(24 * time.Hour),
	})
	require.NoError(t, err)

	row, err := st.PutSetting(ctx, "other", "local", "self")
	require.NoError(t, err)

	assert.Equal(t, at.Add(maxClockSkew).UnixNano()+1, row.UpdatedAt.UnixNano(),
		"the write clock is clamped to now+maxClockSkew, not dragged 24h ahead")
}

// TestSettingsClockSeededFromStoredStamps is the P2-S regression: a backward
// wall-clock step (NTP correction, VM resume) must not make rows this node
// already holds un-winnable — the clock is seeded from the highest stored
// stamp on open, so the next write still supersedes them.
func TestSettingsClockSeededFromStoredStamps(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "node.db")

	first, err := Open(ctx, path)
	require.NoError(t, err)

	at := time.Now()
	stored := at.Add(30 * time.Second) // ahead of the wall clock we will resume with

	_, err = first.MergeRemoteSetting(ctx, Setting{
		Key:       "k",
		Value:     "peer",
		Version:   1,
		Writer:    "peer",
		UpdatedAt: stored,
	})
	require.NoError(t, err)
	require.NoError(t, first.Close(ctx))

	reopened, err := Open(ctx, path)
	require.NoError(t, err)

	t.Cleanup(func() { _ = reopened.Close(ctx) })

	frozenClock(reopened, at.Add(-time.Hour)) // clock stepped back

	row, err := reopened.PutSetting(ctx, "k", "local", "self")
	require.NoError(t, err)

	assert.Greater(t, row.UpdatedAt.UnixNano(), stored.UnixNano(),
		"after a backward clock step the node must still supersede rows it already holds")
}
