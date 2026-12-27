package ingress

import (
	"io"
	"net/http"
	"strings"
	"sync"

	"github.com/quic-go/quic-go"
	"golang.org/x/net/websocket"

	"github.com/YuriyVodyasov/llm-router/internal/framing"
	"github.com/YuriyVodyasov/llm-router/internal/gen/tunnel"
	"github.com/YuriyVodyasov/llm-router/internal/metrics"
	"github.com/YuriyVodyasov/llm-router/internal/transport"
	"github.com/YuriyVodyasov/llm-router/internal/tunnelfb"
)

func handleWSClient(w http.ResponseWriter, r *http.Request, stream *quic.Stream, id uint64) {
	metrics.WSUpgrades.WithLabelValues(metrics.LabelIngress, metrics.ResultAttempt).Inc()

	if !waitForUpgrade(w, stream) {
		return
	}

	serveWSBridge(w, r, stream, id)
}

// waitForUpgrade waits for the 101 from egress.
func waitForUpgrade(w http.ResponseWriter, stream *quic.Stream) bool {
	frame, err := framing.ReadFrame(stream)
	if err != nil {
		writeOllamaError(w, http.StatusBadGateway, "ws upgrade failed: "+err.Error())
		metrics.WSUpgrades.WithLabelValues(metrics.LabelIngress, metrics.ResultFail).Inc()

		return false
	}

	msg := tunnelfb.ParseMessage(frame)
	if msg.PayloadType() != tunnel.PayloadHttpResponse {
		writeOllamaError(w, http.StatusBadGateway, "unexpected upgrade response")
		metrics.WSUpgrades.WithLabelValues(metrics.LabelIngress, metrics.ResultFail).Inc()

		return false
	}

	resp, ok := tunnelfb.HTTPResponsePayloadOf(msg)
	if !ok {
		writeOllamaError(w, http.StatusBadGateway, "bad upgrade payload")

		return false
	}

	if resp.Status() != http.StatusSwitchingProtocols {
		writeOllamaError(w, int(resp.Status()), "upgrade rejected")
		metrics.WSUpgrades.WithLabelValues(metrics.LabelIngress, metrics.ResultFail).Inc()

		return false
	}

	return true
}

// serveWSBridge hijacks the client connection and bridges it with the tunnel.
//
// The bridge owns both pump directions: the first one to finish (error or clean
// end) tears the other down — closing the client connection and canceling the
// stream's read and write sides — and both are joined before the handler
// returns. The previous code returned on the first error and left the sibling
// running, so it kept reading the tunnel and wrote into a client connection the
// deferred Close had already closed.
func serveWSBridge(w http.ResponseWriter, r *http.Request, stream *quic.Stream, id uint64) {
	server := websocket.Server{Handler: func(clientConn *websocket.Conn) {
		metrics.WSUpgrades.WithLabelValues(metrics.LabelIngress, metrics.ResultOK).Inc()

		errCh := make(chan error, transport.WSPumpCount)

		var pumps sync.WaitGroup
		pumps.Go(func() { pumpClientToTunnel(id, clientConn, stream, errCh) })
		pumps.Go(func() { pumpTunnelToClient(stream, clientConn, errCh) })

		<-errCh //nolint:errcheck // first pump to finish tears the other down; the error is the trigger, not an outcome

		// The survivor is blocked on the peer of the direction that just died:
		// a client Read or a tunnel ReadFrame. Closing the client connection and
		// canceling the stream is what makes that read return, so both pumps can
		// be joined instead of outliving the hijacked connection.
		_ = clientConn.Close()

		stream.CancelRead(tunnelfb.ErrWSBridgeClosed)
		stream.CancelWrite(tunnelfb.ErrWSBridgeClosed)

		pumps.Wait()
	}}

	server.ServeHTTP(w, r)
}

// pumpClientToTunnel relays client WebSocket frames into tunnel StreamChunks.
func pumpClientToTunnel(id uint64, clientConn *websocket.Conn, stream *quic.Stream, errCh chan<- error) {
	buf := transport.GetReadBuf()
	defer transport.PutReadBuf(buf)

	for {
		n, readErr := clientConn.Read(*buf)

		if n > 0 {
			chunk := tunnelfb.ClientChunk(id, (*buf)[:n], false)

			writeErr := framing.WriteFrame(stream, chunk)
			if writeErr != nil {
				errCh <- writeErr

				return
			}
		}

		if readErr != nil {
			final := tunnelfb.ClientChunk(id, nil, true)
			_ = framing.WriteFrame(stream, final)

			errCh <- readErr

			return
		}
	}
}

// pumpTunnelToClient relays tunnel StreamChunks into client WebSocket frames.
func pumpTunnelToClient(stream *quic.Stream, clientConn *websocket.Conn, errCh chan<- error) {
	for {
		frame, err := framing.ReadFrame(stream)
		if err != nil {
			errCh <- err

			return
		}

		msg := tunnelfb.ParseMessage(frame)

		chunk, ok := tunnelfb.StreamChunkPayloadOf(msg)
		if !ok {
			continue
		}

		data := chunk.DataBytes()

		if len(data) > 0 {
			_, writeErr := clientConn.Write(data)
			if writeErr != nil {
				errCh <- writeErr

				return
			}
		}

		if chunk.IsFinal() {
			errCh <- io.EOF

			return
		}
	}
}

func isWebSocketRequest(r *http.Request) bool {
	return strings.EqualFold(r.Header.Get("Upgrade"), "websocket")
}
