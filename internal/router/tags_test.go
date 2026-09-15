package router

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/YuriyVodyasov/llm-router/internal/membership"
	"github.com/YuriyVodyasov/llm-router/internal/tunnelfb"
)

func peerWithModels(id string, models ...string) membership.Peer {
	state := tunnelfb.NodeStateInfo{ID: id, Hostname: id}

	for _, name := range models {
		state.Models = append(state.Models, tunnelfb.ModelEntry{Name: name, Size: 100})
	}

	return membership.Peer{ID: id, Addr: id + ":4433", LastSeen: now(), State: &state}
}

func TestAggregateModelsMergesAndDeduplicates(t *testing.T) {
	self := []tunnelfb.ModelEntry{{Name: "llama3.2:latest", Size: 100}}
	peers := []membership.Peer{
		peerWithModels("a", "llama3.2:latest", "qwen:7b"),
		peerWithModels("b", "qwen:7b"),
		peerWithModels("c"), // no models
	}

	got := AggregateModels(self, peers)

	assert.ElementsMatch(t, []tunnelfb.ModelEntry{
		{Name: "llama3.2:latest", Size: 100},
		{Name: "qwen:7b", Size: 100},
	}, got)
}

func TestAggregateKeepsLargestSizeOnConflict(t *testing.T) {
	self := []tunnelfb.ModelEntry{{Name: "m", Size: 500}}
	peers := []membership.Peer{
		peerWithModels("big", "m"),
	}
	peers[0].State.Models[0].Size = 900

	got := AggregateModels(self, peers)

	assert.Equal(t, []tunnelfb.ModelEntry{{Name: "m", Size: 900}}, got)
}

func TestAggregateIgnoresUnsyncedPeers(t *testing.T) {
	bare := membership.Peer{ID: "ghost", Addr: "ghost:4433", LastSeen: now()} // State == nil

	got := AggregateModels(nil, []membership.Peer{bare})

	assert.Empty(t, got)
}

func TestAggregateSelfOnly(t *testing.T) {
	self := []tunnelfb.ModelEntry{{Name: "solo", Size: 1}}

	got := AggregateModels(self, nil)

	assert.Equal(t, self, got)
}
