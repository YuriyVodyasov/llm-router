package egress

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	flatbuffers "github.com/google/flatbuffers/go"
	"github.com/quic-go/quic-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/net/websocket"

	"github.com/YuriyVodyasov/llm-router/internal/framing"
	"github.com/YuriyVodyasov/llm-router/internal/gen/tunnel"
	"github.com/YuriyVodyasov/llm-router/internal/mtls"
	"github.com/YuriyVodyasov/llm-router/internal/quicx"
	"github.com/YuriyVodyasov/llm-router/internal/tunnelfb"
)

// TestWSBridgeTearsDownSurvivingPump is the egress half of the P2-D regression
// (see the ingress twin for the full rationale).
//
// handleWebSocket used to wait for the first pump error and return, leaving the
// other pump running: it kept reading the tunnel and could write into the
// upstream connection the deferred Close had already closed. The bridge must
// therefore cancel the tunnel stream itself before returning — a clean FIN from
// the caller's stream.Close would leave the stream half-open, where the peer
// keeps writing into a bridge nobody is pumping.
//
// The fake upstream drops the WebSocket immediately after the handshake, so the
// upstream→tunnel pump fails first and the tunnel stream is exactly the
// surviving side.
func TestWSBridgeTearsDownSurvivingPump(t *testing.T) {
	paths, err := mtls.GenerateDevCerts(t.TempDir())
	require.NoError(t, err)

	upstreamConnected := make(chan struct{}, 1)
	upstreamMayClose := make(chan struct{})

	upstream := httptest.NewServer(&websocket.Server{Handler: func(conn *websocket.Conn) {
		upstreamConnected <- struct{}{}

		<-upstreamMayClose

		_ = conn.Close()
	}})
	defer upstream.Close()

	cfg := Config{
		ListenAddr: "127.0.0.1:0",
		OllamaURL:  upstream.URL,
		CertFile:   paths.ServerCert,
		KeyFile:    paths.ServerKey,
		CAFile:     paths.CA,
	}

	srv, ln, err := Start(cfg)
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()

	go srv.Serve(ctx, ln)

	clientTLS, err := mtls.LoadMTLSConfig("client", paths.ClientCert, paths.ClientKey, paths.CA, "egress")
	require.NoError(t, err)

	conn, err := quicx.DialQUIC(ctx, ln.Addr().String(), clientTLS, quicx.QuicConfig(false, false))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.CloseWithError(0, "test") })

	stream, err := conn.OpenStreamSync(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { _ = stream.Close() })

	req := httptest.NewRequest(http.MethodGet, "/api/ps/ws", http.NoBody)
	req.Header.Set("Upgrade", "websocket")
	req.Header.Set("Connection", "Upgrade")
	req.Header.Set("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
	req.Header.Set("Sec-WebSocket-Version", "13")

	require.NoError(t, framing.WriteFrame(stream, tunnelfb.BuildHTTPRequest(1, req, true)))

	// The bridge is established once the 101 arrives; from then on the client
	// holds its side of the stream open and sends nothing.
	frame, err := framing.ReadFrame(stream)
	require.NoError(t, err, "the bridge must accept the upgrade")

	msg := tunnelfb.ParseMessage(frame)
	require.Equal(t, tunnel.PayloadHttpResponse, msg.PayloadType())

	table := &flatbuffers.Table{}
	require.True(t, msg.Payload(table))

	resp := new(tunnel.HttpResponse)
	resp.Init(table.Bytes, table.Pos)
	require.EqualValues(t, http.StatusSwitchingProtocols, resp.Status())

	// Let the upstream end only now: the pump error must not race the 101, or
	// the teardown reset can reach the client before it reads the upgrade.
	select {
	case <-upstreamConnected:
	case <-time.After(5 * time.Second):
		t.Fatal("the egress did not dial the upstream")
	}

	close(upstreamMayClose)

	_, readErr := framing.ReadFrame(stream)

	var streamErr *quic.StreamError
	require.ErrorAs(t, readErr, &streamErr,
		"the bridge must cancel the tunnel stream, not leave it half-open for the peer to write into")
	assert.Equal(t, tunnelfb.ErrWSBridgeClosed, streamErr.ErrorCode,
		"the bridge must use its own abort code so the peer can tell a deliberate teardown from a transport error")
}
