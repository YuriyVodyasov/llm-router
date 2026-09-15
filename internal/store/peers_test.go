package store

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPeersReplaceAndLoad(t *testing.T) {
	st := openTestStore(t)

	ctx := context.Background()

	peerA := PeerSnapshot{
		ID:       "peer-a",
		Addr:     "10.0.0.1:4433",
		Gen:      2,
		LastSeen: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
	}

	peerB := PeerSnapshot{
		ID:        "peer-b",
		Addr:      "10.0.0.2:4433",
		Gen:       7,
		StateJSON: `{"id":"peer-b","hostname":"node-b"}`,
		LastSeen:  time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC),
	}

	require.NoError(t, st.ReplacePeers(ctx, []PeerSnapshot{peerB, peerA}))

	loaded, err := st.LoadPeers(ctx)
	require.NoError(t, err)
	require.Len(t, loaded, 2)
	assert.Equal(t, "peer-a", loaded[0].ID, "ordered by id")
	assert.Equal(t, "peer-b", loaded[1].ID)
	assert.Equal(t, uint64(7), loaded[1].Gen)
	assert.Empty(t, loaded[0].StateJSON, "unsynced peer has no state")
	assert.True(t, peerA.LastSeen.Equal(loaded[0].LastSeen))
	assert.True(t, peerB.LastSeen.Equal(loaded[1].LastSeen))

	// Replace-all semantics: a smaller snapshot fully overwrites.
	require.NoError(t, st.ReplacePeers(ctx, []PeerSnapshot{peerB}))

	loaded, err = st.LoadPeers(ctx)
	require.NoError(t, err)
	require.Len(t, loaded, 1)
	assert.Equal(t, "peer-b", loaded[0].ID)
}
