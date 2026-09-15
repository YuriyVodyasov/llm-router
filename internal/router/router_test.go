package router

import (
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/YuriyVodyasov/llm-router/internal/membership"
	"github.com/YuriyVodyasov/llm-router/internal/tunnelfb"
)

func now() time.Time {
	return time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
}

// peerWith builds an alive, fully-synced peer.
// peerWith builds a synced peer; Shared defaults true like a real node.
func peerWith(id string, mutate func(*tunnelfb.NodeStateInfo)) membership.Peer {
	state := tunnelfb.NodeStateInfo{ID: id, Hostname: id, Shared: true}
	if mutate != nil {
		mutate(&state)
	}

	return membership.Peer{
		ID:       id,
		Addr:     id + ":4433",
		Gen:      1,
		LastSeen: now(),
		State:    &state,
	}
}

func withModels(names ...string) func(*tunnelfb.NodeStateInfo) {
	return func(state *tunnelfb.NodeStateInfo) {
		for _, name := range names {
			state.Models = append(state.Models, tunnelfb.ModelEntry{Name: name})
		}
	}
}

func TestDecidePrefersPeerWithModel(t *testing.T) {
	peers := []membership.Peer{
		peerWith("idle", withModels("llama3.2:latest")),
		peerWith("busy", func(s *tunnelfb.NodeStateInfo) {
			withModels("llama3.2:latest")(s)
			s.LoadPercent = DefaultLoadCeiling
		}),
	}

	d := Decide(peers, SelfView{}, Request{Model: "llama3.2", HasModel: true}, now())

	assert.Equal(t, ActionRemote, d.Action)
	assert.Equal(t, "idle:4433", d.PeerAddr, "busy peer must be filtered out")
	assert.Equal(t, "model-candidate", d.Reason)
}

func TestDecideRejectsWhenAllPeersBusy(t *testing.T) {
	peers := []membership.Peer{
		peerWith("occupied", func(s *tunnelfb.NodeStateInfo) {
			withModels("llama3.2:latest")(s)
			s.UserOccupied = true
		}),
		peerWith("overloaded", func(s *tunnelfb.NodeStateInfo) {
			s.LoadPercent = 100
			withModels("llama3.2:latest")(s)
		}),
	}

	d := Decide(peers, SelfView{}, Request{Model: "llama3.2", HasModel: true}, now())

	assert.Equal(t, ActionReject, d.Action)
	assert.Equal(t, "all-peers-busy", d.Reason)
}

func TestDecideSkipsUnsharedPeers(t *testing.T) {
	peers := []membership.Peer{
		// Lead candidate is not sharing — must be filtered out of routing.
		peerWith("unshared", func(s *tunnelfb.NodeStateInfo) {
			withModels("llama3.2:latest")(s)
			s.Shared = false
		}),
		// A sharing peer with the model remains eligible.
		peerWith("sharing", withModels("llama3.2:latest")),
	}

	d := Decide(peers, SelfView{}, Request{Model: "llama3.2", HasModel: true}, now())

	assert.Equal(t, ActionRemote, d.Action)
	assert.Equal(t, "sharing:4433", d.PeerAddr, "unshared peer must not be routed to")
	assert.Equal(t, "model-candidate", d.Reason)
}

func TestDecideRejectsWhenNoPeerShares(t *testing.T) {
	peers := []membership.Peer{
		peerWith("a", func(s *tunnelfb.NodeStateInfo) {
			withModels("llama3.2:latest")(s)
			s.Shared = false
		}),
		peerWith("b", func(s *tunnelfb.NodeStateInfo) {
			withModels("llama3.2:latest")(s)
			s.Shared = false
		}),
	}

	d := Decide(peers, SelfView{}, Request{Model: "llama3.2", HasModel: true}, now())

	assert.Equal(t, ActionReject, d.Action)
	assert.Equal(t, "all-peers-busy", d.Reason)
}

func TestDecideSelfModelBeatsAllBusy(t *testing.T) {
	self := SelfView{Models: []tunnelfb.ModelEntry{{Name: "llama3.2:latest"}}}

	peers := []membership.Peer{
		peerWith("occupied", func(s *tunnelfb.NodeStateInfo) {
			withModels("llama3.2:latest")(s)
			s.UserOccupied = true
		}),
	}

	d := Decide(peers, self, Request{Model: "llama3.2", HasModel: true}, now())

	assert.Equal(t, ActionLocal, d.Action)
	assert.Equal(t, "self-has-model", d.Reason)
}

func TestDecideSelfFastPathWhenModelIsLocalOnly(t *testing.T) {
	self := SelfView{Models: []tunnelfb.ModelEntry{{Name: "qwen:7b"}}}

	d := Decide(nil, self, Request{Model: "qwen", HasModel: true}, now())

	assert.Equal(t, ActionLocal, d.Action)
	assert.Equal(t, "self-has-model", d.Reason)
}

func TestDecideLeastLoadedWhenModelNowhere(t *testing.T) {
	peers := []membership.Peer{
		peerWith("loaded", func(s *tunnelfb.NodeStateInfo) { s.LoadPercent = 70 }),
		peerWith("quiet", func(s *tunnelfb.NodeStateInfo) { s.LoadPercent = 10 }),
	}

	d := Decide(peers, SelfView{}, Request{Model: "unknown-model", HasModel: true}, now())

	assert.Equal(t, ActionRemote, d.Action, "remote gives the authoritative Ollama error")
	assert.Equal(t, "quiet:4433", d.PeerAddr)
	assert.Equal(t, "least-loaded", d.Reason)
}

func TestDecideLocalWhenNoPeersAtAll(t *testing.T) {
	d := Decide(nil, SelfView{}, Request{Model: "llama3.2", HasModel: true}, now())

	assert.Equal(t, ActionLocal, d.Action)
	assert.Equal(t, "no-peers", d.Reason)
}

func TestDecideLocalForModellessRequests(t *testing.T) {
	d := Decide([]membership.Peer{peerWith("a", nil)}, SelfView{}, Request{}, now())

	assert.Equal(t, ActionLocal, d.Action)
	assert.Equal(t, "no-model", d.Reason)
}

func TestDecideScoringLoadThenVRAM(t *testing.T) {
	equalLoad := func(load uint8) func(*tunnelfb.NodeStateInfo) {
		return func(s *tunnelfb.NodeStateInfo) { s.LoadPercent = load }
	}

	peers := []membership.Peer{
		peerWith("high-load", equalLoad(50)),
		peerWith("low-load", equalLoad(20)),
	}

	d := Decide(peers, SelfView{}, Request{Model: "m", HasModel: true}, now())
	assert.Equal(t, "low-load:4433", d.PeerAddr)

	tie := []membership.Peer{
		peerWith("small-vram", func(s *tunnelfb.NodeStateInfo) {
			s.LoadPercent = 30
			s.VRAMTotalMB = 8000
			s.VRAMUsedMB = 4000
		}),
		peerWith("big-vram", func(s *tunnelfb.NodeStateInfo) {
			s.LoadPercent = 30
			s.VRAMTotalMB = 24000
			s.VRAMUsedMB = 4000
		}),
	}

	d = Decide(tie, SelfView{}, Request{Model: "m", HasModel: true}, now())
	assert.Equal(t, "big-vram:4433", d.PeerAddr, "equal load → more free VRAM wins")

	stable := []membership.Peer{
		peerWith("zzz", equalLoad(30)),
		peerWith("aaa", equalLoad(30)),
	}

	d = Decide(stable, SelfView{}, Request{Model: "m", HasModel: true}, now())
	assert.Equal(t, "aaa:4433", d.PeerAddr, "full tie → deterministic by ID")
}

func TestDecideScoringRTTBreaksTies(t *testing.T) {
	equalLoad := func(load uint8) func(*tunnelfb.NodeStateInfo) {
		return func(s *tunnelfb.NodeStateInfo) { s.LoadPercent = load }
	}

	// Same load and VRAM: the measured-faster peer wins over a measured
	// slower one.
	raced := []membership.Peer{
		peerWith("slow", equalLoad(30)),
		peerWith("fast", equalLoad(30)),
	}
	raced[0].RTTMs = 40
	raced[1].RTTMs = 5

	d := Decide(raced, SelfView{}, Request{Model: "m", HasModel: true}, now())
	assert.Equal(t, "fast:4433", d.PeerAddr, "lower RTT wins on full tie")

	// A real measurement beats an unmeasured peer even with a higher value.
	known := []membership.Peer{
		peerWith("measured-slow", equalLoad(30)),
		peerWith("blind", equalLoad(30)),
	}
	known[0].RTTMs = 500

	d = Decide(known, SelfView{}, Request{Model: "m", HasModel: true}, now())
	assert.Equal(t, "measured-slow:4433", d.PeerAddr, "known RTT beats unknown")

	// Load still dominates: a busy-ish peer never wins by being close.
	loadFirst := []membership.Peer{
		peerWith("near-fast", equalLoad(29)),
		peerWith("far-light", equalLoad(10)),
	}
	loadFirst[0].RTTMs = 1

	d = Decide(loadFirst, SelfView{}, Request{Model: "m", HasModel: true}, now())
	assert.Equal(t, "far-light:4433", d.PeerAddr, "load dominates over RTT")
}

func TestDecideIgnoresUnsyncedPeers(t *testing.T) {
	bare := membership.Peer{ID: "ghost", Addr: "ghost:4433", LastSeen: now()} // State == nil

	d := Decide([]membership.Peer{bare}, SelfView{}, Request{Model: "m", HasModel: true}, now())

	assert.Equal(t, ActionLocal, d.Action)
	assert.Equal(t, "no-peers", d.Reason)
}

func TestParseRequest(t *testing.T) {
	tests := []struct {
		name      string
		method    string
		path      string
		body      string
		wantModel string
		wantHas   bool
	}{
		{
			name:      "generate",
			method:    http.MethodPost,
			path:      "/api/generate",
			body:      `{"model":"llama3.2","prompt":"hi"}`,
			wantModel: "llama3.2",
			wantHas:   true,
		},
		{
			name:      "chat",
			method:    http.MethodPost,
			path:      "/api/chat",
			body:      `{"model":"qwen:14b","messages":[]}`,
			wantModel: "qwen:14b",
			wantHas:   true,
		},
		{name: "wrong method", method: http.MethodGet, path: "/api/generate", body: `{"model":"x"}`},
		{name: "unroutable path", method: http.MethodPost, path: "/api/pull", body: `{"model":"x"}`},
		{name: "empty model", method: http.MethodPost, path: "/api/generate", body: `{"prompt":"hi"}`},
		{name: "garbage body", method: http.MethodPost, path: "/api/generate", body: `not-json`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := ParseRequest(tt.method, tt.path, []byte(tt.body))
			assert.Equal(t, tt.wantHas, got.HasModel)
			assert.Equal(t, tt.wantModel, got.Model)
		})
	}
}

func TestHasModelTagMatching(t *testing.T) {
	models := []tunnelfb.ModelEntry{{Name: "llama3.2:latest"}, {Name: "qwen2.5-coder:7b"}}

	assert.True(t, hasModel(models, "llama3.2:latest"), "exact match")
	assert.True(t, hasModel(models, "llama3.2"), "tag-less matches :any single tag")
	assert.False(t, hasModel(models, "llama3.2:7b"), "must not match a different tag")
	assert.False(t, hasModel(models, "llam"), "prefix alone is not enough")
	assert.False(t, hasModel(models, "qwen2.5"), ":7b is a specific tag, not fuzzy")
}

func TestActionString(t *testing.T) {
	cases := []struct {
		action Action
		want   string
	}{
		{ActionLocal, "local"},
		{ActionRemote, "remote"},
		{ActionReject, "reject"},
		{Action(99), "unknown"},
	}

	for _, tc := range cases {
		assert.Equal(t, tc.want, tc.action.String())
	}
}
