package ingress

import (
	"io"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/YuriyVodyasov/llm-router/internal/mtls"
	"github.com/YuriyVodyasov/llm-router/internal/quicx"
)

// TestStartBodyPumpCopiesPooledPrefixOutOfPool guards P0-A.
//
// The probe buffer handed to a streaming request is a view into probeBufPool,
// and handleHTTP returns that view to the pool the moment the handler unwinds
// — which can land *before* the pump goroutine reads its prefix: a fast peer
// error finishes the response while the client is still streaming its body, so
// the handler (and thus probeBufPool.Put) runs ahead of pump.run. If the pump
// retained the caller's slice, the next request would overwrite the same array
// under a still-live prefix read and leak one request's body bytes into
// another's StreamChunk frame. The fix copies the prefix into a private array
// before the goroutine is launched; this asserts the pump no longer shares the
// caller's backing array, so a later pool recycle is harmless.
func TestStartBodyPumpCopiesPooledPrefixOutOfPool(t *testing.T) {
	paths, err := mtls.GenerateDevCerts(t.TempDir())
	require.NoError(t, err)

	addr, _ := startHoldingPeer(t, paths)

	conn, err := quicx.DialQUIC(t.Context(), addr, testClientTLS(t, paths), quicx.QuicConfig(false, false))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.CloseWithError(0, "test done") })

	stream, err := conn.OpenStreamSync(t.Context())
	require.NoError(t, err)

	srv := routerServer(t, "", nil)

	// A probe-sized prefix routes the request through the streaming pump
	// (bodyComplete is decided by the caller, not startBodyPump). Zeroed so a
	// private copy is provably a distinct array.
	src := make([]byte, probeCap)

	// An empty rest makes the pump forward the prefix and finish at once, so the
	// test stays deterministic regardless of the goroutine's scheduling.
	pump := srv.startBodyPump(stream, 1, src, io.NopCloser(strings.NewReader("")))

	// The crux: pump.prefix must NOT alias the caller's pooled array, otherwise a
	// probeBufPool.Put/Get (the recycled array is reused by the next request)
	// races the goroutine's later read of the same array — P0-A.
	require.NotSame(t, &pump.prefix[0], &src[0],
		"startBodyPump must copy the pooled prefix so the async read never sees a recycled array")
}
