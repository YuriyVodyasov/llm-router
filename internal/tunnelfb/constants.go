package tunnelfb

import (
	"github.com/quic-go/quic-go"
)

// Wire constants derived from schema/tunnel.fbs (StreamChunk.direction) and RFC 9000 §20.2 (application stream-error
// range). Both transport roles must agree on these values byte-for-byte — they are the single owner of the wire
// contract, so they live here next to the FlatBuffers builders that emit them.
const (
	// DirectionClientToServer is StreamChunk.direction for request-body and client→server WebSocket frames
	// (schema/tunnel.fbs, StreamChunk.direction).
	DirectionClientToServer byte = 0

	// DirectionServerToClient is StreamChunk.direction for response and server→client WebSocket frames
	// (schema/tunnel.fbs, StreamChunk.direction).
	DirectionServerToClient byte = 1

	// ErrBodyTooLarge aborts a tunnel stream whose body outgrew the -max-body cap; it surfaces as a 413 when the response
	// has not started yet. The application range starts at 0x100 per RFC 9000 §20.2.
	ErrBodyTooLarge quic.StreamErrorCode = 0x100

	// ErrWSBridgeClosed aborts a WebSocket tunnel stream once one of the two bridge pump directions has ended, so the
	// peer's pump unblocks immediately instead of waiting for the connection's idle timeout. Distinct from ErrBodyTooLarge
	// so the two aborts stay distinguishable on the wire.
	ErrWSBridgeClosed quic.StreamErrorCode = 0x101

	// ChunkSize bounds the data carried in a single StreamChunk frame: both the client→server body chunk and the
	// server→client WS frame carry at most this many bytes. It is the wire-visible size (the peer reads frames of this
	// order), so it lives here next to the direction/error constants as the single owner of the wire contract.
	ChunkSize = 32 * 1024
)
