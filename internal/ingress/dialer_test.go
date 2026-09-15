package ingress

import (
	"context"
	"crypto/tls"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/YuriyVodyasov/llm-router/internal/mtls"
	"github.com/YuriyVodyasov/llm-router/internal/quicx"
)

// startHoldingPeer runs a real QUIC listener that accepts connections and
// keeps them open; it returns the dial address and counts handshakes.
// Both sides must share the same certPaths (one CA).
func startHoldingPeer(t *testing.T, paths *mtls.DevCertPaths) (string, *atomic.Int64) {
	t.Helper()

	serverTLS, err := mtls.LoadMTLSConfig("server", paths.ServerCert, paths.ServerKey, paths.CA, "")
	require.NoError(t, err)

	listener, err := quicx.ListenQUIC("127.0.0.1:0", serverTLS, quicx.QuicConfig(false, false))
	require.NoError(t, err)

	t.Cleanup(func() { _ = listener.Close() })

	handshakes := &atomic.Int64{}
	ctx := t.Context()

	go func() {
		for {
			conn, acceptErr := listener.Accept(ctx)
			if acceptErr != nil {
				return
			}

			handshakes.Add(1)

			go func(c *quic.Conn) {
				<-c.Context().Done() // hold until the peer goes away
			}(conn)
		}
	}()

	return listener.Addr().String(), handshakes
}

func testClientTLS(t *testing.T, paths *mtls.DevCertPaths) *tls.Config {
	t.Helper()

	cfg, err := mtls.LoadMTLSConfig("client", paths.ClientCert, paths.ClientKey, paths.CA, "egress")
	require.NoError(t, err)

	return cfg
}

func newCacheWithPeer(t *testing.T) (*quicx.ConnCache, string, *atomic.Int64) {
	t.Helper()

	paths, err := mtls.GenerateDevCerts(t.TempDir())
	require.NoError(t, err)

	addr, handshakes := startHoldingPeer(t, paths)

	return quicx.NewConnCache(testClientTLS(t, paths), false), addr, handshakes
}

func TestConnCacheSingleFlightSharesOneDial(t *testing.T) {
	cache, addr, handshakes := newCacheWithPeer(t)

	const callers = 10

	conns := make([]quicx.Connection, callers)

	var wg sync.WaitGroup

	for i := range callers {
		wg.Add(1)

		go func(slot int) {
			defer wg.Done()

			conn, dialErr := cache.Get(t.Context(), addr)
			assert.NoError(t, dialErr)

			conns[slot] = conn
		}(i)
	}

	wg.Wait()

	// The listener counts a handshake shortly after the client dial returns.
	require.Eventually(t, func() bool { return handshakes.Load() == 1 },
		3*time.Second, 10*time.Millisecond, "concurrent gets must share a single dial")

	for _, conn := range conns {
		assert.Same(t, any(conns[0]), any(conn), "every caller must receive the same connection")
	}
}

func TestConnCacheDropClosesConnAndRedials(t *testing.T) {
	cache, addr, handshakes := newCacheWithPeer(t)

	first, err := cache.Get(t.Context(), addr)
	require.NoError(t, err)

	require.Eventually(t, func() bool { return handshakes.Load() == 1 },
		3*time.Second, 10*time.Millisecond)

	cache.Drop(addr)

	// The dropped connection must actually close, not leak.
	select {
	case <-first.Context().Done():
	case <-time.After(3 * time.Second):
		t.Fatal("dropped connection must be closed")
	}

	second, err := cache.Get(context.Background(), addr)
	require.NoError(t, err)
	require.Eventually(t, func() bool { return handshakes.Load() == 2 },
		3*time.Second, 10*time.Millisecond, "post-drop request must redial")

	// A cached hit returns without a fresh dial; the cache now holds `second`.
	achieve, err := cache.Get(t.Context(), addr)
	require.NoError(t, err)
	assert.Same(t, any(second), any(achieve), "fresh connection must be cached")
}
