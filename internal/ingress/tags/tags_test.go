package tags

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/YuriyVodyasov/llm-router/internal/membership"
	"github.com/YuriyVodyasov/llm-router/internal/tunnelfb"
)

type fakeSource struct {
	self  []tunnelfb.ModelEntry
	peers []membership.Peer
}

func (f *fakeSource) SelfModels() []tunnelfb.ModelEntry { return f.self }
func (f *fakeSource) Peers() []membership.Peer          { return f.peers }

func syncedPeer(id string, models ...string) membership.Peer {
	state := tunnelfb.NodeStateInfo{ID: id, Hostname: id}

	for _, name := range models {
		state.Models = append(state.Models, tunnelfb.ModelEntry{Name: name, Size: 10})
	}

	return membership.Peer{ID: id, Addr: id + ":4433", LastSeen: time.Now(), State: &state}
}

func TestCacheMergesSelfAndPeers(t *testing.T) {
	src := &fakeSource{
		self: []tunnelfb.ModelEntry{{Name: "local-model", Size: 1}},
		peers: []membership.Peer{
			syncedPeer("a", "llama3.2:latest"),
			syncedPeer("b", "llama3.2:latest", "qwen:7b"),
		},
	}

	c := New(src, DefaultTTL)

	body, ok := c.Body()
	require.True(t, ok, "body must be built")

	var payload struct {
		Models []struct {
			Name string `json:"name"`
			Size uint64 `json:"size"`
		} `json:"models"`
	}

	require.NoError(t, json.Unmarshal(body, &payload))

	names := make([]string, 0, len(payload.Models))
	for _, m := range payload.Models {
		names = append(names, m.Name)
	}

	assert.ElementsMatch(t, []string{"local-model", "llama3.2:latest", "qwen:7b"}, names)
}

func TestCacheCachedWithinTTL(t *testing.T) {
	calls := 0
	src := &countingSource{self: func() []tunnelfb.ModelEntry {
		calls++

		return []tunnelfb.ModelEntry{{Name: "m"}}
	}}

	c := New(src, DefaultTTL)

	for range 3 {
		body, ok := c.Body()
		require.True(t, ok)
		require.Contains(t, string(body), `"name":"m"`)
	}

	assert.Equal(t, 1, calls, "within TTL the cached body must be served")
}

func TestCacheNilSource(t *testing.T) {
	c := New(nil, DefaultTTL)

	body, ok := c.Body()
	require.True(t, ok, "nil source must yield an empty payload, not an error")

	var payload struct {
		Models []struct {
			Name string `json:"name"`
		} `json:"models"`
	}

	require.NoError(t, json.Unmarshal(body, &payload))
	assert.Empty(t, payload.Models)
}

// countingSource counts SelfModels calls.
type countingSource struct {
	self func() []tunnelfb.ModelEntry
}

func (c *countingSource) SelfModels() []tunnelfb.ModelEntry { return c.self() }
func (c *countingSource) Peers() []membership.Peer          { return nil }
