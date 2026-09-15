package membership

import (
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/YuriyVodyasov/llm-router/internal/framing"
	"github.com/YuriyVodyasov/llm-router/internal/mtls"
	"github.com/YuriyVodyasov/llm-router/internal/quicx"
	"github.com/YuriyVodyasov/llm-router/internal/tunnelfb"
)

// startCountingSyncServer runs a QUIC accept loop that counts handshakes
// and handles the control stream exchange, keeping connections open so
// they can be reused by the cached-connection logic.
func startCountingSyncServer(t *testing.T, syncer *Syncer, paths *mtls.DevCertPaths) (string, *atomic.Int64) {
	t.Helper()

	serverTLS, err := mtls.LoadMTLSConfig("server", paths.ServerCert, paths.ServerKey, paths.CA, "")
	require.NoError(t, err)

	listener, err := quicx.ListenQUIC("127.0.0.1:0", serverTLS, quicx.QuicConfig(false, false))
	require.NoError(t, err)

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
				for {
					stream, streamErr := c.AcceptStream(ctx)
					if streamErr != nil {
						_ = c.CloseWithError(0, "done")

						return
					}

					frame, readErr := framing.ReadFrame(stream)
					if readErr != nil {
						return
					}

					state, ok := tunnelfb.ParseNodeState(frame)
					if !ok {
						return
					}

					info := tunnelfb.NodeStateInfoOf(state)
					syncer.HandleIncoming(ctx, stream, info.ID, c.RemoteAddr().String(), &info)
				}
			}(conn)
		}
	}()

	t.Cleanup(func() { _ = listener.Close() })

	return listener.Addr().String(), handshakes
}

// TestSyncWithReusesCachedConnection: the first SyncWith dials;
// subsequent SyncWith calls on the same address must not create
// additional QUIC handshakes.
func TestSyncWithReusesCachedConnection(t *testing.T) {
	paths, genErr := mtls.GenerateDevCerts(t.TempDir())
	require.NoError(t, genErr)

	clientTLS, err := mtls.LoadMTLSConfig("client", paths.ClientCert, paths.ClientKey, paths.CA, "egress")
	require.NoError(t, err)

	table := New(Config{SelfID: "client-node"})
	self := func() tunnelfb.NodeStateInfo {
		return tunnelfb.NodeStateInfo{ID: "client-node", Generation: 1, Hostname: "laptop"}
	}

	syncer := NewSyncer(table, quicx.NewConnCache(clientTLS, false), self)

	addr, handshakes := startCountingSyncServer(t, syncer, paths)

	require.NoError(t, syncer.SyncWith(t.Context(), addr))
	require.Eventually(t, func() bool { return handshakes.Load() == 1 },
		3*time.Second, 10*time.Millisecond, "first SyncWith must perform one handshake")

	require.NoError(t, syncer.SyncWith(t.Context(), addr))
	assert.Equal(t, int64(1), handshakes.Load(),
		"cached connection must not trigger an extra handshake")
}

// TestSyncWithCacheCloseAll: CloseAll closes cached connections so the
// next SyncWith must dial again.
func TestSyncWithCacheCloseAll(t *testing.T) {
	paths, genErr := mtls.GenerateDevCerts(t.TempDir())
	require.NoError(t, genErr)

	clientTLS, err := mtls.LoadMTLSConfig("client", paths.ClientCert, paths.ClientKey, paths.CA, "egress")
	require.NoError(t, err)

	table := New(Config{SelfID: "client-node"})
	self := func() tunnelfb.NodeStateInfo {
		return tunnelfb.NodeStateInfo{ID: "client-node", Generation: 1, Hostname: "laptop"}
	}

	syncer := NewSyncer(table, quicx.NewConnCache(clientTLS, false), self)

	addr, handshakes := startCountingSyncServer(t, syncer, paths)

	require.NoError(t, syncer.SyncWith(t.Context(), addr))
	require.Eventually(t, func() bool { return handshakes.Load() == 1 },
		3*time.Second, 10*time.Millisecond)

	syncer.CloseAll()

	require.NoError(t, syncer.SyncWith(t.Context(), addr))
	require.Eventually(t, func() bool { return handshakes.Load() == 2 },
		3*time.Second, 10*time.Millisecond, "post-CloseAll SyncWith must redial")
}

// TestPeerGetSingleFlightSharesOneDial verifies concurrent SyncWith calls
// for the same address share a single dial via single-flight.
func TestPeerGetSingleFlightSharesOneDial(t *testing.T) {
	paths, genErr := mtls.GenerateDevCerts(t.TempDir())
	require.NoError(t, genErr)

	clientTLS, err := mtls.LoadMTLSConfig("client", paths.ClientCert, paths.ClientKey, paths.CA, "egress")
	require.NoError(t, err)

	table := New(Config{SelfID: "client-node"})
	self := func() tunnelfb.NodeStateInfo {
		return tunnelfb.NodeStateInfo{ID: "client-node", Generation: 1, Hostname: "laptop"}
	}

	syncer := NewSyncer(table, quicx.NewConnCache(clientTLS, false), self)

	addr, handshakes := startCountingSyncServer(t, syncer, paths)

	const callers = 10

	var wg sync.WaitGroup
	errs := make(chan error, callers)

	for range make([]struct{}, callers) {
		wg.Go(func() {
			errs <- syncer.SyncWith(t.Context(), addr)
		})
	}

	wg.Wait()
	close(errs)

	for err := range errs {
		require.NoError(t, err)
	}

	require.Eventually(t, func() bool { return handshakes.Load() == 1 },
		3*time.Second, 10*time.Millisecond, "concurrent SyncWith must share a single handshake")
}

// TestControlAndDataShareOneConnection proves the shared-cache contract: a
// control sync and a data-plane stream to the same peer ride ONE QUIC
// connection (one handshake). The egress demultiplexes streams by their
// first frame, so sharing the connection is safe.
func TestControlAndDataShareOneConnection(t *testing.T) {
	paths, genErr := mtls.GenerateDevCerts(t.TempDir())
	require.NoError(t, genErr)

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
				for {
					stream, streamErr := c.AcceptStream(ctx)
					if streamErr != nil {
						_ = c.CloseWithError(0, "done")

						return
					}

					frame, readErr := framing.ReadFrame(stream)
					if readErr != nil {
						return
					}

					// Control streams answer the sync exchange; data streams
					// are just drained. Both keep the connection alive so the
					// handshake-count contract stays meaningful.
					if _, ok := tunnelfb.ParseNodeState(frame); ok {
						_ = framing.WriteFrame(stream, tunnelfb.BuildNodeState(tunnelfb.NodeStateInfo{
							ID: "server-node", Generation: 1,
						}))
					}
				}
			}(conn)
		}
	}()

	clientTLS, tlsErr := mtls.LoadMTLSConfig("client", paths.ClientCert, paths.ClientKey, paths.CA, "egress")
	require.NoError(t, tlsErr)

	shared := quicx.NewConnCache(clientTLS, false)

	table := New(Config{SelfID: "client-node"})
	self := func() tunnelfb.NodeStateInfo {
		return tunnelfb.NodeStateInfo{ID: "client-node", Generation: 1, Hostname: "laptop"}
	}

	syncer := NewSyncer(table, shared, self)

	addr := listener.Addr().String()

	// Control plane: one sync exchange.
	require.NoError(t, syncer.SyncWith(t.Context(), addr))

	// Data plane: a proxied request through the SAME cache.
	conn, dialErr := shared.Get(t.Context(), addr)
	require.NoError(t, dialErr)

	stream, openErr := conn.OpenStreamSync(t.Context())
	require.NoError(t, openErr)

	req, buildErr := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://egress/api/tags", http.NoBody)
	require.NoError(t, buildErr)

	require.NoError(t, framing.WriteFrame(stream, tunnelfb.BuildHTTPRequest(1, req, false)))

	require.NoError(t, stream.Close())

	require.Eventually(t, func() bool { return handshakes.Load() == 1 },
		3*time.Second, 10*time.Millisecond,
		"control and data planes must share a single handshake per peer")
}
