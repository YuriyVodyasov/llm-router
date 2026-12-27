// Package transport holds the shared transport-tuning knobs of the two transport roles (ingress and egress): the
// WebSocket pump count, the upstream header bound and the pooled read buffer. The wire format itself (frames,
// FlatBuffers, the 32 KiB StreamChunk size, direction/error constants) stays in internal/tunnelfb — this package owns
// only the tuning, never the wire.
package transport

import (
	"sync"
	"time"

	"github.com/YuriyVodyasov/llm-router/internal/tunnelfb"
)

const (
	// WSPumpCount is the number of concurrent pumps per WebSocket bridge.
	WSPumpCount = 2

	// UpstreamHeaderTimeout bounds waiting for the local Ollama's response HEADERS while leaving the body unbounded: a
	// hung Ollama must fail the request instead of holding it forever, but legitimate cold model loads (headers arrive
	// only with the first generated chunk) may take minutes. The owned Transport also gives each server its own
	// keep-alive pool.
	UpstreamHeaderTimeout = 2 * time.Minute
)

// readBufPool reuses the 32 KiB I/O scratch buffers across requests and streams instead of allocating one per
// request/stream. The buffer size is the wire chunk size (tunnelfb.ChunkSize), so the pump writes at most one chunk
// per iteration.
//
//nolint:gochecknoglobals // package-level pool shared across all servers
var readBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, tunnelfb.ChunkSize)

		return &b
	},
}

// GetReadBuf returns a 32 KiB scratch buffer; the caller must PutReadBuf it back.
func GetReadBuf() *[]byte {
	return readBufPool.Get().(*[]byte) //nolint:forcetypeassert // pool.New always returns *[]byte
}

// PutReadBuf returns a buffer from GetReadBuf to the pool.
func PutReadBuf(buf *[]byte) {
	readBufPool.Put(buf)
}
