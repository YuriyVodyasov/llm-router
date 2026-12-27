package ingress

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/net/websocket"

	"github.com/YuriyVodyasov/llm-router/internal/framing"
	"github.com/YuriyVodyasov/llm-router/internal/mtls"
	"github.com/YuriyVodyasov/llm-router/internal/quicx"
	"github.com/YuriyVodyasov/llm-router/internal/tunnelfb"
)

// TestWSBridgeTearsDownSurvivingPump is the P2-D regression.
//
// serveWSBridge used to wait for the first pump error and return, leaving the
// other pump alive: it kept reading the tunnel (the handler was already gone)
// and, on its way out, wrote the final chunk into a client connection the
// deferred Close had already closed. The surviving pump is only unblockable by
// tearing the bridge down explicitly — the fake egress here never writes and
// never closes, so a stream left open stays open until the QUIC idle timeout.
//
// The assertion is therefore the teardown itself: after the WebSocket client
// leaves, the tunnel stream must be canceled promptly (the parked ReadFrame on
// the fake egress returns an error) and the handler must return.
func TestWSBridgeTearsDownSurvivingPump(t *testing.T) {
	paths, err := mtls.GenerateDevCerts(t.TempDir())
	require.NoError(t, err)

	serverTLS, err := mtls.LoadMTLSConfig("server", paths.ServerCert, paths.ServerKey, paths.CA, "")
	require.NoError(t, err)

	ln, err := quicx.ListenQUIC("127.0.0.1:0", serverTLS, quicx.QuicConfig(false, false))
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()

	// Fake egress: accept the one stream and park in ReadFrame. It writes
	// nothing, so the ingress pumpTunnelToClient blocks on the read; only the
	// bridge canceling the stream can end it.
	streamEnded := make(chan error, 1)

	go func() {
		conn, acceptErr := ln.Accept(ctx)
		if acceptErr != nil {
			streamEnded <- acceptErr

			return
		}

		stream, streamErr := conn.AcceptStream(ctx)
		if streamErr != nil {
			streamEnded <- streamErr

			return
		}

		for {
			_, readErr := framing.ReadFrame(stream)
			if readErr != nil {
				streamEnded <- readErr

				return
			}
		}
	}()

	clientTLS, err := mtls.LoadMTLSConfig("client", paths.ClientCert, paths.ClientKey, paths.CA, "egress")
	require.NoError(t, err)

	conn, err := quicx.DialQUIC(ctx, ln.Addr().String(), clientTLS, quicx.QuicConfig(false, false))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.CloseWithError(0, "test") })

	stream, err := conn.OpenStreamSync(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { _ = stream.Close() })

	handlerReturned := make(chan struct{})

	httpSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer close(handlerReturned)

		serveWSBridge(w, r, stream, 1)
	}))
	defer httpSrv.Close()

	client, err := websocket.Dial("ws"+strings.TrimPrefix(httpSrv.URL, "http"), "", "http://127.0.0.1/")
	require.NoError(t, err)

	// The bridge now runs both pumps with the tunnel side parked in ReadFrame.
	// The client leaving makes pumpClientToTunnel report its read error.
	require.NoError(t, client.Close())

	select {
	case bridgeErr := <-streamEnded:
		var streamErr *quic.StreamError
		require.ErrorAs(t, bridgeErr, &streamErr,
			"the tunnel stream must be canceled, not left open")
		assert.Equal(t, tunnelfb.ErrWSBridgeClosed, streamErr.ErrorCode,
			"the bridge must use its own abort code so the peer can tell a deliberate teardown from a transport error")
	case <-time.After(8 * time.Second):
		t.Fatal("the tunnel stream stayed open after the client left; the surviving pump was not torn down")
	}

	select {
	case <-handlerReturned:
	case <-time.After(8 * time.Second):
		t.Fatal("serveWSBridge did not join both pumps before returning")
	}
}
