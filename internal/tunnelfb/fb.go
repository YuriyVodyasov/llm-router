package tunnelfb

import (
	"math"
	"net/http"
	"slices"
	"sync"

	flatbuffers "github.com/google/flatbuffers/go"

	"github.com/YuriyVodyasov/llm-router/internal/gen/tunnel"
)

// builderPool reuses FlatBuffers builders across calls to avoid per-request
// allocations; Reset() truncates internal state for alloc-free reuse.
//
//nolint:gochecknoglobals // package-level pool shared across all callers
var builderPool = sync.Pool{
	New: func() any {
		return flatbuffers.NewBuilder(256) //nolint:mnd // initial capacity for typical frames
	},
}

func getBuilder() *flatbuffers.Builder {
	//nolint:forcetypeassert // pool.New always returns *flatbuffers.Builder
	return builderPool.Get().(*flatbuffers.Builder)
}

// String-vector layout used by the generated headers-vector accessors:
// single-byte elements on 4-byte alignment.
const (
	vecElemSize  = 1
	vecElemAlign = 4
)

// BuildHTTPRequest serializes an incoming HTTP request head into a FlatBuffers
// Message. The body streams separately as StreamChunk(direction=0) frames
// until is_final.
func BuildHTTPRequest(id uint64, r *http.Request, isWS bool) []byte {
	builder := getBuilder()
	builder.Reset()

	method := builder.CreateString(r.Method)
	path := builder.CreateString(r.URL.RequestURI())
	contentType := builder.CreateString(r.Header.Get("Content-Type"))
	headersVec := buildHeadersVector(builder, r.Header)

	tunnel.HttpRequestStart(builder)
	tunnel.HttpRequestAddId(builder, id)
	tunnel.HttpRequestAddMethod(builder, method)
	tunnel.HttpRequestAddPath(builder, path)
	tunnel.HttpRequestAddHeaders(builder, headersVec)
	tunnel.HttpRequestAddContentType(builder, contentType)
	tunnel.HttpRequestAddIsWebsocket(builder, isWS)

	req := tunnel.HttpRequestEnd(builder)

	return finishMessage(builder, tunnel.PayloadHttpRequest, req)
}

// LoadInfo is egress-side load piggybacked on response frames
// (docs/architecture.md). Zero value means "not reported".
type LoadInfo struct {
	Percent  uint8
	Inflight uint32
	Queue    uint32
}

// ZeroLoadInfo is the "not reported" reading — the zero value of LoadInfo,
// as a named helper so call sites read as intent.
func ZeroLoadInfo() LoadInfo {
	return LoadInfo{Percent: 0, Inflight: 0, Queue: 0}
}

// BuildHTTPResponse serializes status + headers (+ optional small body) and
// piggybacks the current egress load.
func BuildHTTPResponse(id uint64, status int, hdr http.Header, body []byte, isFinal, isWS bool, load LoadInfo) []byte {
	if status < 0 || status > math.MaxUint16 {
		status = http.StatusInternalServerError
	}

	builder := getBuilder()
	builder.Reset()

	headersVec := buildHeadersVector(builder, hdr)

	var bodyOff flatbuffers.UOffsetT

	if len(body) > 0 {
		bodyOff = builder.CreateByteVector(body)
	}

	tunnel.HttpResponseStart(builder)
	tunnel.HttpResponseAddId(builder, id)
	tunnel.HttpResponseAddStatus(builder, uint16(status))
	tunnel.HttpResponseAddHeaders(builder, headersVec)

	if len(body) > 0 {
		tunnel.HttpResponseAddBody(builder, bodyOff)
	}

	tunnel.HttpResponseAddIsFinal(builder, isFinal)
	tunnel.HttpResponseAddIsWebsocket(builder, isWS)
	tunnel.HttpResponseAddLoadPercent(builder, load.Percent)
	tunnel.HttpResponseAddInflight(builder, load.Inflight)
	tunnel.HttpResponseAddQueue(builder, load.Queue)

	resp := tunnel.HttpResponseEnd(builder)

	return finishMessage(builder, tunnel.PayloadHttpResponse, resp)
}

// BuildStreamChunk builds a data chunk (used for HTTP body streaming and WS
// frames). The zero LoadInfo on non-final (or non-egress) chunks decodes as
// "not reported".
func BuildStreamChunk(id uint64, data []byte, isFinal bool, direction byte, load LoadInfo) []byte {
	builder := getBuilder()
	builder.Reset()

	var dataOff flatbuffers.UOffsetT

	if len(data) > 0 {
		dataOff = builder.CreateByteVector(data)
	}

	tunnel.StreamChunkStart(builder)
	tunnel.StreamChunkAddId(builder, id)

	if len(data) > 0 {
		tunnel.StreamChunkAddData(builder, dataOff)
	}

	tunnel.StreamChunkAddIsFinal(builder, isFinal)
	tunnel.StreamChunkAddDirection(builder, direction)
	tunnel.StreamChunkAddLoadPercent(builder, load.Percent)
	tunnel.StreamChunkAddInflight(builder, load.Inflight)
	tunnel.StreamChunkAddQueue(builder, load.Queue)

	chunk := tunnel.StreamChunkEnd(builder)

	return finishMessage(builder, tunnel.PayloadStreamChunk, chunk)
}

// ClientChunk builds a client→server body chunk (direction=0, zero LoadInfo).
// The ingress side never piggybacks load telemetry on request-body chunks.
func ClientChunk(id uint64, data []byte, isFinal bool) []byte {
	return BuildStreamChunk(id, data, isFinal, DirectionClientToServer, ZeroLoadInfo())
}

// StreamChunkLoadOf reads the piggybacked load fields from a decoded
// StreamChunk; absent fields decode as zero ("not reported").
func StreamChunkLoadOf(chunk *tunnel.StreamChunk) LoadInfo {
	return LoadInfo{
		Percent:  chunk.LoadPercent(),
		Inflight: chunk.Inflight(),
		Queue:    chunk.Queue(),
	}
}

// ParseMessage returns the root Message table.
func ParseMessage(buf []byte) *tunnel.Message {
	return tunnel.GetRootAsMessage(buf, 0)
}

// ModelEntry is one model of a node's local registry.
type ModelEntry struct {
	Name string `json:"name"`
	Size uint64 `json:"size"`
}

// SettingEntry is one replicated cluster setting carried in NodeState;
// receivers merge it into their local DB last-writer-wins.
type SettingEntry struct {
	Key       string `json:"key"`
	Value     string `json:"value"`
	Version   uint64 `json:"version"`
	UpdatedAt int64  `json:"updated_at"` // unix nanos of the winning write
	Writer    string `json:"writer"`     // node ID that produced the winning write
}

// NodeStateInfo carries a node's identity, capacity, availability and load
// for control-plane exchange (see docs/architecture.md).
type NodeStateInfo struct {
	ID         string `json:"id"`
	Generation uint64 `json:"generation"`
	Hostname   string `json:"hostname"`
	Version    string `json:"version"`

	GPU           string  `json:"gpu"`
	GPUCount      uint32  `json:"gpu_count"`
	VRAMTotalMB   uint64  `json:"vram_total_mb"`
	CPUCores      uint32  `json:"cpu_cores"`
	RAMMB         uint64  `json:"ram_mb"`
	RAMUsedMB     uint64  `json:"ram_used_mb"`
	SwapTotalMB   uint64  `json:"swap_total_mb"`
	SwapUsedMB    uint64  `json:"swap_used_mb"`
	Load1         float32 `json:"load1"`
	IsUserMachine bool    `json:"is_user_machine"`
	UserOccupied  bool    `json:"user_occupied"`
	Shared        bool    `json:"shared"`

	Models []ModelEntry `json:"models,omitempty"`

	Settings []SettingEntry `json:"settings,omitempty"`

	Inflight       uint32 `json:"inflight"`
	Queue          uint32 `json:"queue"`
	LoadPercent    uint8  `json:"load_percent"`
	GPUUtilPercent uint8  `json:"gpu_util_percent"`
	VRAMUsedMB     uint64 `json:"vram_used_mb"`
}

// BuildNodeState serializes a cluster NodeState announcement.
func BuildNodeState(state NodeStateInfo) []byte {
	builder := getBuilder()
	builder.Reset()

	id := builder.CreateString(state.ID)
	hostname := builder.CreateString(state.Hostname)
	version := builder.CreateString(state.Version)
	gpu := builder.CreateString(state.GPU)

	modelsVec := buildModelsVector(builder, state.Models)
	settingsVec := buildSettingsVector(builder, state.Settings)

	tunnel.NodeStateStart(builder)
	tunnel.NodeStateAddId(builder, id)
	tunnel.NodeStateAddGeneration(builder, state.Generation)
	tunnel.NodeStateAddHostname(builder, hostname)
	tunnel.NodeStateAddVersion(builder, version)
	tunnel.NodeStateAddGpu(builder, gpu)
	tunnel.NodeStateAddGpuCount(builder, state.GPUCount)
	tunnel.NodeStateAddVramTotalMb(builder, state.VRAMTotalMB)
	tunnel.NodeStateAddCpuCores(builder, state.CPUCores)
	tunnel.NodeStateAddRamMb(builder, state.RAMMB)
	tunnel.NodeStateAddRamUsedMb(builder, state.RAMUsedMB)
	tunnel.NodeStateAddSwapTotalMb(builder, state.SwapTotalMB)
	tunnel.NodeStateAddSwapUsedMb(builder, state.SwapUsedMB)
	tunnel.NodeStateAddLoad1(builder, state.Load1)
	tunnel.NodeStateAddIsUserMachine(builder, state.IsUserMachine)
	tunnel.NodeStateAddUserOccupied(builder, state.UserOccupied)
	tunnel.NodeStateAddModels(builder, modelsVec)
	tunnel.NodeStateAddSettings(builder, settingsVec)
	tunnel.NodeStateAddInflight(builder, state.Inflight)
	tunnel.NodeStateAddQueue(builder, state.Queue)
	tunnel.NodeStateAddLoadPercent(builder, state.LoadPercent)
	tunnel.NodeStateAddGpuUtilPercent(builder, state.GPUUtilPercent)
	tunnel.NodeStateAddVramUsedMb(builder, state.VRAMUsedMB)
	tunnel.NodeStateAddShare(builder, state.Shared)

	stateOff := tunnel.NodeStateEnd(builder)

	return finishMessage(builder, tunnel.PayloadNodeState, stateOff)
}

// buildModelsVector serializes entries into a [ModelInfo] vector.
func buildModelsVector(builder *flatbuffers.Builder, models []ModelEntry) flatbuffers.UOffsetT {
	offsets := make([]flatbuffers.UOffsetT, 0, len(models))

	for _, model := range models {
		name := builder.CreateString(model.Name)

		tunnel.ModelInfoStart(builder)
		tunnel.ModelInfoAddName(builder, name)
		tunnel.ModelInfoAddSize(builder, model.Size)

		offsets = append(offsets, tunnel.ModelInfoEnd(builder))
	}

	return finishOffsetsVector(builder, offsets)
}

// buildSettingsVector serializes entries into a [SettingEntry] vector.
func buildSettingsVector(builder *flatbuffers.Builder, settings []SettingEntry) flatbuffers.UOffsetT {
	offsets := make([]flatbuffers.UOffsetT, 0, len(settings))

	for _, setting := range settings {
		key := builder.CreateString(setting.Key)
		value := builder.CreateString(setting.Value)
		writer := builder.CreateString(setting.Writer)

		tunnel.SettingEntryStart(builder)
		tunnel.SettingEntryAddKey(builder, key)
		tunnel.SettingEntryAddValue(builder, value)
		tunnel.SettingEntryAddVersion(builder, setting.Version)
		tunnel.SettingEntryAddUpdatedAt(builder, setting.UpdatedAt)
		tunnel.SettingEntryAddWriter(builder, writer)

		offsets = append(offsets, tunnel.SettingEntryEnd(builder))
	}

	return finishOffsetsVector(builder, offsets)
}

// finishOffsetsVector appends table offsets back-to-front: FlatBuffers
// vectors are built in reverse.
func finishOffsetsVector(builder *flatbuffers.Builder, offsets []flatbuffers.UOffsetT) flatbuffers.UOffsetT {
	builder.StartVector(len(offsets), vecElemSize, vecElemAlign)

	for _, off := range slices.Backward(offsets) {
		builder.PrependUOffsetT(off)
	}

	return builder.EndVector(len(offsets))
}

// ParseNodeState decodes a NodeState message frame; ok is false when the
// payload is not a NodeState or lacks its table.
func ParseNodeState(frame []byte) (*tunnel.NodeState, bool) {
	return NodeStatePayloadOf(ParseMessage(frame))
}

// NodeStatePayloadOf extracts the NodeState table from a Message already
// demultiplexed by payload type.
func NodeStatePayloadOf(msg *tunnel.Message) (*tunnel.NodeState, bool) {
	if msg.PayloadType() != tunnel.PayloadNodeState {
		return nil, false
	}

	table := &flatbuffers.Table{}
	if !msg.Payload(table) {
		return nil, false
	}

	state := new(tunnel.NodeState)
	state.Init(table.Bytes, table.Pos)

	return state, true
}

// HTTPRequestPayloadOf extracts the HttpRequest table from a Message already
// demultiplexed by payload type.
func HTTPRequestPayloadOf(msg *tunnel.Message) (*tunnel.HttpRequest, bool) {
	if msg.PayloadType() != tunnel.PayloadHttpRequest {
		return nil, false
	}

	table := &flatbuffers.Table{}
	if !msg.Payload(table) {
		return nil, false
	}

	req := new(tunnel.HttpRequest)
	req.Init(table.Bytes, table.Pos)

	return req, true
}

// StreamChunkPayloadOf extracts the StreamChunk table from a Message already
// demultiplexed by payload type.
func StreamChunkPayloadOf(msg *tunnel.Message) (*tunnel.StreamChunk, bool) {
	if msg.PayloadType() != tunnel.PayloadStreamChunk {
		return nil, false
	}

	table := &flatbuffers.Table{}
	if !msg.Payload(table) {
		return nil, false
	}

	chunk := new(tunnel.StreamChunk)
	chunk.Init(table.Bytes, table.Pos)

	return chunk, true
}

// HTTPResponsePayloadOf extracts the HttpResponse table from a Message already
// demultiplexed by payload type.
func HTTPResponsePayloadOf(msg *tunnel.Message) (*tunnel.HttpResponse, bool) {
	if msg.PayloadType() != tunnel.PayloadHttpResponse {
		return nil, false
	}

	table := &flatbuffers.Table{}
	if !msg.Payload(table) {
		return nil, false
	}

	resp := new(tunnel.HttpResponse)
	resp.Init(table.Bytes, table.Pos)

	return resp, true
}

// NodeStateInfoOf copies generated-table accessors into a plain struct.
func NodeStateInfoOf(state *tunnel.NodeState) NodeStateInfo {
	models := make([]ModelEntry, 0, state.ModelsLength())

	for i := range state.ModelsLength() {
		var model tunnel.ModelInfo

		if state.Models(&model, i) {
			models = append(models, ModelEntry{
				Name: string(model.Name()),
				Size: model.Size(),
			})
		}
	}

	settings := make([]SettingEntry, 0, state.SettingsLength())

	for i := range state.SettingsLength() {
		var setting tunnel.SettingEntry

		if state.Settings(&setting, i) {
			settings = append(settings, SettingEntry{
				Key:       string(setting.Key()),
				Value:     string(setting.Value()),
				Version:   setting.Version(),
				UpdatedAt: setting.UpdatedAt(),
				Writer:    string(setting.Writer()),
			})
		}
	}

	return NodeStateInfo{
		ID:             string(state.Id()),
		Generation:     state.Generation(),
		Hostname:       string(state.Hostname()),
		Version:        string(state.Version()),
		GPU:            string(state.Gpu()),
		GPUCount:       state.GpuCount(),
		VRAMTotalMB:    state.VramTotalMb(),
		CPUCores:       state.CpuCores(),
		RAMMB:          state.RamMb(),
		RAMUsedMB:      state.RamUsedMb(),
		SwapTotalMB:    state.SwapTotalMb(),
		SwapUsedMB:     state.SwapUsedMb(),
		Load1:          state.Load1(),
		IsUserMachine:  state.IsUserMachine(),
		UserOccupied:   state.UserOccupied(),
		Shared:         state.Share(),
		Models:         models,
		Settings:       settings,
		Inflight:       state.Inflight(),
		Queue:          state.Queue(),
		LoadPercent:    state.LoadPercent(),
		GPUUtilPercent: state.GpuUtilPercent(),
		VRAMUsedMB:     state.VramUsedMb(),
	}
}

// buildHeadersVector serializes an http.Header into a [Header] vector.
func buildHeadersVector(builder *flatbuffers.Builder, hdr http.Header) flatbuffers.UOffsetT {
	totalVals := 0
	for _, vals := range hdr {
		totalVals += len(vals)
	}

	offsets := make([]flatbuffers.UOffsetT, 0, totalVals)

	for k, vals := range hdr {
		for _, v := range vals {
			keyOff := builder.CreateString(k)
			valOff := builder.CreateString(v)

			tunnel.HeaderStart(builder)
			tunnel.HeaderAddKey(builder, keyOff)
			tunnel.HeaderAddValue(builder, valOff)

			offsets = append(offsets, tunnel.HeaderEnd(builder))
		}
	}

	return finishOffsetsVector(builder, offsets)
}

func finishMessage(builder *flatbuffers.Builder, payloadType tunnel.Payload, payload flatbuffers.UOffsetT) []byte {
	tunnel.MessageStart(builder)
	tunnel.MessageAddPayloadType(builder, payloadType)
	tunnel.MessageAddPayload(builder, payload)

	msg := tunnel.MessageEnd(builder)

	// FinishMessageBuffer stamps the "TUNL" file identifier (file_identifier
	// in schema/tunnel.fbs) at the end of every frame. Readers use
	// GetRootAsMessage, which ignores the magic, so old and new nodes parse
	// each other (ADR-004).
	tunnel.FinishMessageBuffer(builder, msg)

	// Copy before returning the builder to the pool: FinishedBytes() is a
	// reference into the builder's internal buffer which Reset() reuses.
	finished := builder.FinishedBytes()
	result := make([]byte, len(finished))
	copy(result, finished)

	builderPool.Put(builder)

	return result
}
