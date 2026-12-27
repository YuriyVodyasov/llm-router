package transport

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/YuriyVodyasov/llm-router/internal/tunnelfb"
)

func TestConstants(t *testing.T) {
	assert.Equal(t, 32*1024, tunnelfb.ChunkSize, "I/O scratch buffer = 32 KiB")
	assert.Equal(t, 2, WSPumpCount, "WebSocket bridge pump count")
	assert.Equal(t, 2*time.Minute, UpstreamHeaderTimeout, "upstream header bound")
}

func TestReadBufRoundTrip(t *testing.T) {
	buf := GetReadBuf()
	require.NotNil(t, buf, "GetReadBuf must return a buffer")
	assert.Len(t, *buf, tunnelfb.ChunkSize, "scratch buffer must be ChunkSize long")

	// Put back and get a fresh one: the pool must hand out non-nil buffers.
	PutReadBuf(buf)

	next := GetReadBuf()
	require.NotNil(t, next, "GetReadBuf must return a buffer after a PutReadBuf")
	assert.Len(t, *next, tunnelfb.ChunkSize)
	PutReadBuf(next)
}
