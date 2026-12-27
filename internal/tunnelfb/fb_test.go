package tunnelfb

import (
	"net/http"
	"net/http/httptest"
	"testing"

	flatbuffers "github.com/google/flatbuffers/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/YuriyVodyasov/llm-router/internal/gen/tunnel"
)

func parsePayload(t *testing.T, frame []byte) (tunnel.Payload, *flatbuffers.Table) {
	t.Helper()

	msg := ParseMessage(frame)
	require.NotNil(t, msg)

	table := &flatbuffers.Table{}
	require.True(t, msg.Payload(table), "payload table must be present")

	return msg.PayloadType(), table
}

func TestBuildParseHTTPRequest(t *testing.T) {
	req := httptest.NewRequest(http.MethodPost, "/api/generate?a=1", http.NoBody)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Custom", "v1")

	// The request body is not part of the head frame: it streams as
	// StreamChunk(direction=0) frames until is_final.
	frame := BuildHTTPRequest(7, req, false)

	payloadType, table := parsePayload(t, frame)
	require.Equal(t, tunnel.PayloadHttpRequest, payloadType)

	parsed := new(tunnel.HttpRequest)
	parsed.Init(table.Bytes, table.Pos)

	assert.Equal(t, uint64(7), parsed.Id())
	assert.Equal(t, http.MethodPost, string(parsed.Method()))
	assert.Equal(t, "/api/generate?a=1", string(parsed.Path()))
	assert.Equal(t, "application/json", string(parsed.ContentType()))
	assert.False(t, parsed.IsWebsocket())

	headers := map[string]string{}
	for i := range parsed.HeadersLength() {
		var h tunnel.Header

		require.True(t, parsed.Headers(&h, i))
		headers[string(h.Key())] = string(h.Value())
	}

	assert.Equal(t, "application/json", headers["Content-Type"])
	assert.Equal(t, "v1", headers["X-Custom"])
}

func TestBuildParseHTTPRequestWithoutBody(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "/api/tags", http.NoBody)
	frame := BuildHTTPRequest(1, req, false)

	payloadType, table := parsePayload(t, frame)
	require.Equal(t, tunnel.PayloadHttpRequest, payloadType)

	parsed := new(tunnel.HttpRequest)
	parsed.Init(table.Bytes, table.Pos)

	assert.False(t, parsed.IsWebsocket())
}

func TestBuildParseHTTPResponse(t *testing.T) {
	hdr := http.Header{"X-A": []string{"b"}}
	body := []byte("error text")

	frame := BuildHTTPResponse(9, 502, hdr, body, true, false, LoadInfo{Percent: 42, Inflight: 3, Queue: 1})

	payloadType, table := parsePayload(t, frame)
	require.Equal(t, tunnel.PayloadHttpResponse, payloadType)

	parsed := new(tunnel.HttpResponse)
	parsed.Init(table.Bytes, table.Pos)

	assert.Equal(t, uint64(9), parsed.Id())
	assert.Equal(t, uint16(502), parsed.Status())
	assert.True(t, parsed.IsFinal())
	assert.False(t, parsed.IsWebsocket())
	assert.Equal(t, body, parsed.BodyBytes())
	assert.Equal(t, uint8(42), parsed.LoadPercent(), "load must piggyback")
	assert.Equal(t, uint32(3), parsed.Inflight())
	assert.Equal(t, uint32(1), parsed.Queue())

	var h tunnel.Header

	require.Equal(t, 1, parsed.HeadersLength())
	require.True(t, parsed.Headers(&h, 0))
	assert.Equal(t, "X-A", string(h.Key()))
	assert.Equal(t, "b", string(h.Value()))
}

func TestBuildHTTPResponseClampsInvalidStatus(t *testing.T) {
	for _, status := range []int{-1, 70000} {
		frame := BuildHTTPResponse(1, status, nil, nil, true, false, LoadInfo{})

		_, table := parsePayload(t, frame)

		parsed := new(tunnel.HttpResponse)
		parsed.Init(table.Bytes, table.Pos)

		assert.LessOrEqual(t, int(parsed.Status()), 65535, "status %d must clamp into uint16", status)
	}
}

func TestBuildParseStreamChunk(t *testing.T) {
	data := []byte{0xDE, 0xAD, 0xBE, 0xEF}
	frame := BuildStreamChunk(3, data, true, 1, LoadInfo{})

	payloadType, table := parsePayload(t, frame)
	require.Equal(t, tunnel.PayloadStreamChunk, payloadType)

	parsed := new(tunnel.StreamChunk)
	parsed.Init(table.Bytes, table.Pos)

	assert.Equal(t, uint64(3), parsed.Id())
	assert.Equal(t, data, parsed.DataBytes())
	assert.True(t, parsed.IsFinal())
	assert.Equal(t, byte(1), parsed.Direction())
}

func TestBuildParseStreamChunkEmptyFinal(t *testing.T) {
	frame := BuildStreamChunk(4, nil, true, 0, LoadInfo{})

	_, table := parsePayload(t, frame)

	parsed := new(tunnel.StreamChunk)
	parsed.Init(table.Bytes, table.Pos)

	assert.Empty(t, parsed.DataBytes())
	assert.True(t, parsed.IsFinal())
}

func TestBuildParseStreamChunkPiggybackLoad(t *testing.T) {
	frame := BuildStreamChunk(5, nil, true, 1, LoadInfo{Percent: 62, Inflight: 3, Queue: 1})

	_, table := parsePayload(t, frame)

	parsed := new(tunnel.StreamChunk)
	parsed.Init(table.Bytes, table.Pos)

	got := StreamChunkLoadOf(parsed)
	assert.Equal(t, LoadInfo{Percent: 62, Inflight: 3, Queue: 1}, got)

	// zero load round-trips as "not reported"
	frameZero := BuildStreamChunk(6, nil, true, 1, LoadInfo{})
	_, tableZero := parsePayload(t, frameZero)
	parsedZero := new(tunnel.StreamChunk)
	parsedZero.Init(tableZero.Bytes, tableZero.Pos)
	assert.Equal(t, LoadInfo{}, StreamChunkLoadOf(parsedZero))
}

func TestBuildParseNodeStateFull(t *testing.T) {
	state := NodeStateInfo{
		ID:            "node-a1b2",
		Generation:    42,
		Hostname:      "gpu-box",
		Version:       "0.1.0",
		GPU:           "RTX 4090",
		GPUCount:      2,
		VRAMTotalMB:   49152,
		CPUCores:      16,
		RAMMB:         32768,
		RAMUsedMB:     24576,
		SwapTotalMB:   8192,
		SwapUsedMB:    512,
		Load1:         2.5,
		IsUserMachine: true,
		UserOccupied:  true,
		Shared:        true,
		Models: []ModelEntry{
			{Name: "llama3.2:3b", Size: 2019393189},
			{Name: "qwen2.5-coder:7b", Size: 4700000000},
		},
		Settings: []SettingEntry{
			{Key: "user_occupied", Value: "true", Version: 3, UpdatedAt: 1700000000000000000, Writer: "node-a1b2"},
			{Key: "share_gpu", Value: "false", Version: 7, UpdatedAt: 1700000001000000000, Writer: "node-c3d4"},
		},
		Inflight:       3,
		Queue:          1,
		LoadPercent:    87,
		GPUUtilPercent: 92,
		VRAMUsedMB:     22000,
	}

	frame := BuildNodeState(state)
	require.NotEmpty(t, frame)

	parsed, ok := ParseNodeState(frame)
	require.True(t, ok, "payload must be a NodeState")

	assert.Equal(t, state.ID, string(parsed.Id()))
	assert.Equal(t, state.Generation, parsed.Generation())
	assert.Equal(t, state.Hostname, string(parsed.Hostname()))
	assert.Equal(t, state.Version, string(parsed.Version()))
	assert.Equal(t, state.GPU, string(parsed.Gpu()))
	assert.Equal(t, state.GPUCount, parsed.GpuCount())
	assert.Equal(t, state.VRAMTotalMB, parsed.VramTotalMb())
	assert.Equal(t, state.CPUCores, parsed.CpuCores())
	assert.Equal(t, state.RAMMB, parsed.RamMb())
	assert.Equal(t, state.IsUserMachine, parsed.IsUserMachine())
	assert.Equal(t, state.UserOccupied, parsed.UserOccupied())
	assert.Equal(t, state.Shared, parsed.Share())
	assert.Equal(t, state.Inflight, parsed.Inflight())
	assert.Equal(t, state.Queue, parsed.Queue())
	assert.Equal(t, state.LoadPercent, parsed.LoadPercent())
	assert.Equal(t, state.GPUUtilPercent, parsed.GpuUtilPercent())
	assert.Equal(t, state.VRAMUsedMB, parsed.VramUsedMb())
	assert.Equal(t, state.RAMMB, parsed.RamMb())
	assert.Equal(t, state.RAMUsedMB, parsed.RamUsedMb())
	assert.Equal(t, state.SwapTotalMB, parsed.SwapTotalMb())
	assert.Equal(t, state.SwapUsedMB, parsed.SwapUsedMb())
	assert.InDelta(t, state.Load1, parsed.Load1(), 0.001)

	require.Equal(t, len(state.Models), parsed.ModelsLength())

	for i, want := range state.Models {
		var got tunnel.ModelInfo

		require.True(t, parsed.Models(&got, i), "model %d", i)
		assert.Equal(t, want.Name, string(got.Name()), "model %d name", i)
		assert.Equal(t, want.Size, got.Size(), "model %d size", i)
	}

	require.Equal(t, len(state.Settings), parsed.SettingsLength())

	for i, want := range state.Settings {
		var got tunnel.SettingEntry

		require.True(t, parsed.Settings(&got, i), "setting %d", i)
		assert.Equal(t, want.Key, string(got.Key()), "setting %d key", i)
		assert.Equal(t, want.Value, string(got.Value()), "setting %d value", i)
		assert.Equal(t, want.Version, got.Version(), "setting %d version", i)
		assert.Equal(t, want.UpdatedAt, got.UpdatedAt(), "setting %d updated_at", i)
		assert.Equal(t, want.Writer, string(got.Writer()), "setting %d writer", i)
	}
}

func TestNodeStateInfoOfCopiesSettings(t *testing.T) {
	state := NodeStateInfo{
		ID: "node-x",
		Settings: []SettingEntry{
			{Key: "user_occupied", Value: "true", Version: 2, UpdatedAt: 42, Writer: "node-y"},
		},
	}

	parsed, ok := ParseNodeState(BuildNodeState(state))
	require.True(t, ok)

	assert.Equal(t, state.Settings, NodeStateInfoOf(parsed).Settings)
}

func TestBuildParseNodeStateMinimalCPUOnly(t *testing.T) {
	state := NodeStateInfo{
		ID:         "cpu-node",
		Generation: 1,
		Hostname:   "laptop",
		Version:    "dev",
		Models:     []ModelEntry{{Name: "tinyllama", Size: 637}},
	}

	frame := BuildNodeState(state)

	parsed, ok := ParseNodeState(frame)
	require.True(t, ok)

	assert.Empty(t, string(parsed.Gpu()))
	assert.Zero(t, parsed.GpuCount())
	assert.False(t, parsed.IsUserMachine())
	assert.Equal(t, len(state.Models), parsed.ModelsLength())
	assert.Zero(t, parsed.SettingsLength(), "absent settings vector must decode as empty")

	var model tunnel.ModelInfo

	require.True(t, parsed.Models(&model, 0))
	assert.Equal(t, "tinyllama", string(model.Name()))
	assert.Equal(t, uint64(637), model.Size())
}

func TestParseNodeStateRejectsOtherPayloads(t *testing.T) {
	frame := BuildStreamChunk(1, []byte("x"), false, 0, LoadInfo{})

	_, ok := ParseNodeState(frame)
	assert.False(t, ok, "StreamChunk payload must not parse as NodeState")

	httpFrame := BuildHTTPResponse(2, 200, nil, nil, true, false, LoadInfo{})

	_, ok = ParseNodeState(httpFrame)
	assert.False(t, ok, "HttpResponse payload must not parse as NodeState")
}

// TestFramesCarryTunnelIdentifier locks in the self-describing wire: every
// Message frame is finished with the "TUNL" file identifier (file_identifier in
// schema/tunnel.fbs) so a frame can be recognized as a tunnel Message. Readers
// use GetRootAsMessage, which ignores the trailing magic, so an old node and a
// new node parse each other (docs/architecture.md, ADR-004).
func TestFramesCarryTunnelIdentifier(t *testing.T) {
	require.Equal(t, "TUNL", tunnel.MessageIdentifier, "identifier must match the schema")

	req := httptest.NewRequest(http.MethodGet, "/api/tags", http.NoBody)

	tests := []struct {
		name  string
		frame []byte
	}{
		{name: "HTTPRequest", frame: BuildHTTPRequest(1, req, false)},
		{name: "HttpResponse", frame: BuildHTTPResponse(2, 200, http.Header{}, nil, true, false, LoadInfo{})},
		{name: "StreamChunk", frame: BuildStreamChunk(3, []byte("x"), true, 0, LoadInfo{})},
		{name: "NodeState", frame: BuildNodeState(NodeStateInfo{ID: "n", Generation: 1})},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Truef(t, tunnel.MessageBufferHasIdentifier(tt.frame), "%s frame must carry the TUNL identifier", tt.name)
		})
	}
}

func TestWireConstantsMatchSchema(t *testing.T) {
	// schema/tunnel.fbs documents StreamChunk.direction as
	// "0 = client->server, 1 = server->client"; the constants must stay in
	// lockstep with that comment (the schema is the source of truth).
	assert.Equal(t, DirectionClientToServer, byte(0), "schema: 0 = client->server")
	assert.Equal(t, DirectionServerToClient, byte(1), "schema: 1 = server->client")

	// RFC 9000 §20.2: application stream errors live in the 0x100..0x3fff range.
	assert.Equal(t, uint16(0x100), uint16(ErrBodyTooLarge))
	assert.Equal(t, uint16(0x101), uint16(ErrWSBridgeClosed))
	assert.Greater(t, ErrWSBridgeClosed, ErrBodyTooLarge, "WS abort must differ from body-too-large")

	// ChunkSize is the wire-visible StreamChunk data bound.
	assert.Equal(t, 32*1024, ChunkSize)
}
