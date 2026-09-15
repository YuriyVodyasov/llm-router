package ingress

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	flatbuffers "github.com/google/flatbuffers/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/YuriyVodyasov/llm-router/internal/gen/tunnel"
	"github.com/YuriyVodyasov/llm-router/internal/membership"
	"github.com/YuriyVodyasov/llm-router/internal/tunnelfb"
)

func syncedPeer(id string, models ...string) membership.Peer {
	state := tunnelfb.NodeStateInfo{ID: id, Hostname: id}

	for _, name := range models {
		state.Models = append(state.Models, tunnelfb.ModelEntry{Name: name, Size: 10})
	}

	return membership.Peer{ID: id, Addr: id + ":4433", LastSeen: time.Now(), State: &state}
}

func TestAggregatedTagsMergesSelfAndPeers(t *testing.T) {
	srv := &server{
		cfg: Config{
			SelfModels: func() []tunnelfb.ModelEntry {
				return []tunnelfb.ModelEntry{{Name: "local-model", Size: 1}}
			},
			Peers: func() []membership.Peer {
				return []membership.Peer{
					syncedPeer("a", "llama3.2:latest"),
					syncedPeer("b", "llama3.2:latest", "qwen:7b"),
				}
			},
		},
	}

	rec := httptest.NewRecorder()

	req := httptest.NewRequest(http.MethodGet, "/api/tags", http.NoBody)
	req.RequestURI = "/api/tags"

	srv.handleHTTP(rec, req)

	res := rec.Result()

	require.Equal(t, http.StatusOK, res.StatusCode)

	var payload struct {
		Models []struct {
			Name string `json:"name"`
			Size uint64 `json:"size"`
		} `json:"models"`
	}

	require.NoError(t, json.NewDecoder(res.Body).Decode(&payload))

	names := make([]string, 0, len(payload.Models))
	for _, m := range payload.Models {
		names = append(names, m.Name)
	}

	assert.ElementsMatch(t, []string{"local-model", "llama3.2:latest", "qwen:7b"}, names)
}

func TestAggregatedTagsCachedWithinTTL(t *testing.T) {
	calls := 0

	srv := &server{
		cfg: Config{
			SelfModels: func() []tunnelfb.ModelEntry {
				calls++

				return []tunnelfb.ModelEntry{{Name: "m"}}
			},
		},
	}

	for range 3 {
		rec := httptest.NewRecorder()

		req := httptest.NewRequest(http.MethodGet, "/api/tags", http.NoBody)
		req.RequestURI = "/api/tags"

		srv.handleHTTP(rec, req)
		require.Equal(t, http.StatusOK, rec.Result().StatusCode)
	}

	assert.Equal(t, 1, calls, "within TTL the cached body must be served")
	assert.Contains(t, string(srv.tagsBody), `"name":"m"`)
}

func TestObservePiggybackLoadFeedsCallback(t *testing.T) {
	type loadReport struct {
		peerID   string
		percent  uint8
		inflight uint32
		queue    uint32
	}

	var got loadReport

	srv := &server{
		cfg: Config{
			ObservePeerLoad: func(peerID string, percent uint8, inflight, queue uint32) {
				got = loadReport{peerID, percent, inflight, queue}
			},
		},
	}

	frame := tunnelfb.BuildHTTPResponse(1, 200, nil, nil, false, false,
		tunnelfb.LoadInfo{Percent: 75, Inflight: 4, Queue: 2})

	msg := tunnelfb.ParseMessage(frame)

	table := &flatbuffers.Table{}
	require.True(t, msg.Payload(table))

	resp := new(tunnel.HttpResponse)
	resp.Init(table.Bytes, table.Pos)

	srv.observeLoadFor("peer-x", resp)

	assert.Equal(t, "peer-x", got.peerID)
	assert.Equal(t, uint8(75), got.percent)
	assert.Equal(t, uint32(4), got.inflight)
	assert.Equal(t, uint32(2), got.queue)
}

func TestObserveChunkLoadFeedsCallbackOnFinalFrame(t *testing.T) {
	type loadReport struct {
		peerID   string
		percent  uint8
		inflight uint32
		queue    uint32
	}

	var got loadReport

	srv := &server{
		cfg: Config{
			ObservePeerLoad: func(peerID string, percent uint8, inflight, queue uint32) {
				got = loadReport{peerID, percent, inflight, queue}
			},
		},
	}

	frame := tunnelfb.BuildStreamChunk(1, nil, true, chunkDirectionServerToClient,
		tunnelfb.LoadInfo{Percent: 10, Inflight: 1, Queue: 0})

	msg := tunnelfb.ParseMessage(frame)

	table := &flatbuffers.Table{}
	require.True(t, msg.Payload(table))

	chunk := new(tunnel.StreamChunk)
	chunk.Init(table.Bytes, table.Pos)

	srv.observeChunkLoad("peer-y", chunk)

	assert.Equal(t, "peer-y", got.peerID)
	assert.Equal(t, uint8(10), got.percent)
	assert.Equal(t, uint32(1), got.inflight)
	assert.Equal(t, uint32(0), got.queue)
}
