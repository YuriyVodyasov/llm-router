package ingress

import (
	"testing"

	flatbuffers "github.com/google/flatbuffers/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/YuriyVodyasov/llm-router/internal/gen/tunnel"
	"github.com/YuriyVodyasov/llm-router/internal/tunnelfb"
)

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

	frame := tunnelfb.BuildStreamChunk(1, nil, true, tunnelfb.DirectionServerToClient,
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
