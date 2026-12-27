package egress

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/quic-go/quic-go"
	"golang.org/x/net/websocket"

	"github.com/YuriyVodyasov/llm-router/internal/framing"
	"github.com/YuriyVodyasov/llm-router/internal/gateway"
	"github.com/YuriyVodyasov/llm-router/internal/gen/tunnel"
	"github.com/YuriyVodyasov/llm-router/internal/metrics"
	"github.com/YuriyVodyasov/llm-router/internal/mtls"
	"github.com/YuriyVodyasov/llm-router/internal/quicx"
	"github.com/YuriyVodyasov/llm-router/internal/transport"
	"github.com/YuriyVodyasov/llm-router/internal/tunnelfb"
	"github.com/YuriyVodyasov/llm-router/internal/units"
)

// Tunnel transport tuning and wire constants.
const (
	statusUpstreamError = http.StatusBadGateway
)

// ControlStreamHandler processes inbound control streams; must write the reply and close the stream.
type ControlStreamHandler func(
	ctx context.Context,
	stream *quic.Stream,
	senderID, senderAddr string,
	state *tunnelfb.NodeStateInfo,
)

type Config struct {
	ListenAddr  string // QUIC listen, e.g. "0.0.0.0:4433"
	OllamaURL   string // e.g. "http://127.0.0.1:11434"
	CertFile    string
	KeyFile     string
	CAFile      string
	EnableQlog  bool
	MetricsAddr string // e.g. ":9091"

	// OnListening, when non-nil, is called once the QUIC and metrics listeners are bound, with the bound address of each
	// (kind "quic"/"metrics").
	OnListening func(kind, addr string)

	// Allow0RTT accepts 0-RTT early data (default on for the trusted-LAN threat model). Early data is replayable within
	// quic-go's anti-replay window — set false when the segment cannot be trusted.
	Allow0RTT bool

	// Control handles cluster control streams; nil ignores them.
	Control ControlStreamHandler

	// Attach receives the built server right after a successful bind, so embedders can read live load (CurrentLoad) for
	// their announcements.
	Attach func(*Server)

	// Gateway, when non-nil, turns inbound Ollama /api/generate and /api/chat requests into calls to an OpenAI-compatible
	// provider instead of the local Ollama.
	Gateway *gateway.Handler
}

// Server carries the egress runtime: config plus live request accounting; build one with Start.
type Server struct {
	cfg Config

	// upstream is the single HTTP client for the local Ollama, created once in Start.
	upstream *http.Client

	// inflight counts proxied HTTP and WebSocket requests; it feeds the load piggybacked on response frames.
	inflight atomic.Int64

	// handlers tracks active connections so shutdown can wait a bounded grace for in-flight work.
	handlers sync.WaitGroup

	// sem bounds concurrent proxied streams; excess gets 503 fast.
	sem chan struct{}

	// lastBusy holds the UnixNano of the most recent local-Ollama 'server busy' answer (HTTP 503); the auto-occupation
	// detector reads it so a saturated local Ollama keeps the node marked busy.
	lastBusy atomic.Int64
}

// saturatingInflight is the concurrency at which load_percent reaches 100.
const saturatingInflight = 8

// Run starts the egress, serves until ctx is canceled and returns after a bounded drain of in-flight handlers.
func Run(ctx context.Context, cfg Config) error {
	srv, listener, err := Start(cfg)
	if err != nil {
		return err
	}

	if cfg.OnListening != nil {
		cfg.OnListening("quic", listener.Addr().String())
	}

	if cfg.Attach != nil {
		cfg.Attach(srv)
	}

	// The metrics server runs on its own goroutine; joinMetrics keeps run from returning while the port is still bound.
	metricsDone := joinMetrics(ctx, cfg.MetricsAddr, cfg.OnListening)

	served := make(chan struct{})
	go func() {
		defer close(served)

		srv.Serve(ctx, listener)
	}()

	<-ctx.Done()

	select {
	case <-served:
	case <-time.After(acceptStopGrace):
		slog.Warn("egress: accept loop did not stop in time", "grace", acceptStopGrace.String())
	}

	handlerDone := make(chan struct{})

	go func() {
		srv.handlers.Wait()

		close(handlerDone)
	}()

	select {
	case <-handlerDone:
	case <-time.After(handlerGrace):
		slog.Warn("egress: in-flight handlers still active after grace, abandoning them", "grace", handlerGrace.String())
	}

	// Release pooled upstream connections before tearing the listener down.
	srv.upstream.CloseIdleConnections()

	// Closed last: quic-go's Listener.Close tears down accepted connections too.
	_ = listener.Close()

	return metricsDone(nil)
}

const (
	// acceptStopGrace bounds waiting for the accept loop to unwind after the listener closes.
	acceptStopGrace = 3 * time.Second

	// handlerGrace bounds waiting for in-flight proxied requests after accepts stopped; generation streams can outlive it
	// and are abandoned.
	handlerGrace = 5 * time.Second
)

// Start builds the runtime and binds the QUIC listener described by cfg; call Serve on the returned listener to
// accept. Exported for tests.
func Start(cfg Config) (*Server, *quic.Listener, error) {
	srv := &Server{
		cfg: cfg,
		upstream: &http.Client{
			// No overall Timeout: Ollama generation streams indefinitely. zero values mirror DefaultTransport; only the header
			// bound is intentional
			Transport: &http.Transport{
				ResponseHeaderTimeout: transport.UpstreamHeaderTimeout,
			},
		},
		inflight: atomic.Int64{},
		handlers: sync.WaitGroup{},
		lastBusy: atomic.Int64{},
		sem:      make(chan struct{}, 2*saturatingInflight), //nolint:mnd // 2× saturation allows burst
	}

	tlsConf, err := mtls.LoadMTLSConfig("server", cfg.CertFile, cfg.KeyFile, cfg.CAFile, "")
	if err != nil {
		return nil, nil, fmt.Errorf("load mTLS config: %w", err)
	}

	listener, err := quicx.ListenQUIC(cfg.ListenAddr, tlsConf, quicx.QuicConfig(cfg.EnableQlog, cfg.Allow0RTT))
	if err != nil {
		return nil, nil, fmt.Errorf("listen QUIC %s: %w", cfg.ListenAddr, err)
	}

	slog.Info("egress: QUIC listening", "listen", srv.cfg.ListenAddr, "ollama", srv.cfg.OllamaURL)

	return srv, listener, nil
}

// Serve accepts connections on ln until it fails (returning is normal on listener close).
func (s *Server) Serve(ctx context.Context, ln *quic.Listener) {
	for {
		conn, acceptErr := ln.Accept(ctx)
		if acceptErr != nil {
			slog.Warn("egress: accept stopped", "error", acceptErr)

			return
		}

		// Detach handler context: in-flight streams must keep flowing after shutdown starts, not die with the accept loop's
		// ctx.
		s.handlers.Go(func() {
			s.handleConn(context.WithoutCancel(ctx), conn)
		})
	}
}

// joinMetrics starts the metrics server (when addr is set) and returns a join that waits, bounded by
// metrics.ShutdownTimeout, for its drain before reporting err.
func joinMetrics(ctx context.Context, addr string, onListening func(kind, addr string)) func(error) error {
	if addr == "" {
		return func(err error) error { return err }
	}

	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", addr)
	if err != nil {
		slog.Warn("egress: metrics listen", "error", err)

		return func(err error) error { return err }
	}

	if onListening != nil {
		onListening("metrics", listener.Addr().String())
	}

	done := make(chan struct{})

	go func() {
		err := metrics.ServeListener(ctx, listener)
		if err != nil {
			slog.Warn("metrics server", "error", err)
		}

		close(done)
	}()

	return func(err error) error {
		select {
		case <-done:
		case <-time.After(metrics.ShutdownTimeout):
			slog.Warn("egress: metrics server did not stop in time", "grace", metrics.ShutdownTimeout.String())
		}

		return err
	}
}

// CurrentLoad snapshots the live tunnel concurrency for self-announcements and response piggybacking. Queue is
// structurally zero (no admission queue).
func (s *Server) CurrentLoad() tunnelfb.LoadInfo {
	current := s.inflight.Load()
	if current <= 0 {
		return tunnelfb.ZeroLoadInfo()
	}

	percent := min(current*units.MaxPercent/saturatingInflight, units.MaxPercent)

	inflight := min(current, math.MaxUint32)

	return tunnelfb.LoadInfo{
		Percent:  uint8(percent),
		Inflight: uint32(inflight),
		Queue:    0,
	}
}

// LastBusy returns the timestamp of the most recent local-Ollama 'server busy' answer (HTTP 503), or the zero time
// when the egress never saw one.
func (s *Server) LastBusy() time.Time {
	nanosec := s.lastBusy.Load()
	if nanosec == 0 {
		return time.Time{}
	}

	return time.Unix(0, nanosec)
}

func (s *Server) handleConn(ctx context.Context, conn *quic.Conn) {
	defer func() { _ = conn.CloseWithError(0, "done") }()

	slog.Info("egress: new connection", "remote", conn.RemoteAddr().String())

	for {
		stream, err := conn.AcceptStream(ctx)
		if err != nil {
			return
		}

		metrics.ActiveStreams.WithLabelValues(metrics.LabelEgress).Inc()

		go s.handleStream(ctx, conn.RemoteAddr().String(), stream)
	}
}

//nolint:funlen // dispatches control vs. data and enforces admission
func (s *Server) handleStream(ctx context.Context, remoteAddr string, stream *quic.Stream) {
	defer func() {
		metrics.ActiveStreams.WithLabelValues(metrics.LabelEgress).Dec()

		_ = stream.Close()
	}()

	start := time.Now()

	frame, err := framing.ReadFrame(stream)
	if err != nil {
		slog.Warn("egress: read frame", "error", err)

		return
	}

	msg := tunnelfb.ParseMessage(frame)

	switch msg.PayloadType() {
	case tunnel.PayloadHttpRequest:
		// data plane — handled below

	case tunnel.PayloadNodeState:
		s.dispatchControl(ctx, remoteAddr, stream, msg)

		return

	case tunnel.PayloadNONE, tunnel.PayloadHttpResponse, tunnel.PayloadStreamChunk:
		slog.Warn("egress: unexpected payload type", "payload_type", msg.PayloadType())

		return
	}

	reqTable, ok := tunnelfb.HTTPRequestPayloadOf(msg)
	if !ok {
		return
	}

	metrics.BytesTransferred.WithLabelValues(metrics.LabelEgress, metrics.DirOut).Add(float64(len(frame)))

	if s.sem != nil {
		select {
		case s.sem <- struct{}{}:
			defer func() { <-s.sem }()
		default:
			s.writeError(stream, reqTable.Id(), "too many concurrent streams")
			metrics.RequestsTotal.WithLabelValues(
				metrics.LabelEgress, string(reqTable.Method()), metrics.StatusLabel(http.StatusServiceUnavailable),
			).Inc()
			metrics.RequestDuration.WithLabelValues(metrics.LabelEgress).Observe(time.Since(start).Seconds())

			return
		}
	}

	if reqTable.IsWebsocket() {
		s.handleWebSocket(stream, reqTable)
		metrics.RequestDuration.WithLabelValues(metrics.LabelEgress).Observe(time.Since(start).Seconds())

		return
	}

	s.inflight.Add(1)
	s.proxyHTTP(ctx, stream, reqTable)
	s.inflight.Add(-1)

	metrics.RequestDuration.WithLabelValues(metrics.LabelEgress).Observe(time.Since(start).Seconds())
}

// dispatchControl hands a NodeState control stream to the cluster handler.
func (s *Server) dispatchControl(ctx context.Context, remoteAddr string, stream *quic.Stream, msg *tunnel.Message) {
	if s.cfg.Control == nil {
		slog.Warn("egress: control stream ignored: no handler configured")

		return
	}

	state, ok := tunnelfb.NodeStatePayloadOf(msg)
	if !ok {
		slog.Warn("egress: control stream: unreadable NodeState payload")

		return
	}

	info := tunnelfb.NodeStateInfoOf(state)

	s.cfg.Control(ctx, stream, info.ID, remoteAddr, &info)
}

func (s *Server) proxyHTTP(ctx context.Context, stream *quic.Stream, reqTable *tunnel.HttpRequest) {
	if s.cfg.Gateway != nil {
		s.proxyGateway(ctx, stream, reqTable)

		return
	}

	target := s.cfg.OllamaURL + string(reqTable.Path())

	// The request body streams in as StreamChunk(direction=client→server) frames: pipe them straight into the upstream
	// request. io.Pipe is unbuffered, so flow control is one chunk (32 KiB) — O(chunk) memory.
	bodyReader, bodyWriter := io.Pipe()

	go s.pumpRequestBody(stream, bodyWriter)

	httpReq, reqErr := http.NewRequestWithContext(
		ctx,
		string(reqTable.Method()),
		target,
		bodyReader,
	)
	if reqErr != nil {
		_ = bodyWriter.CloseWithError(reqErr)
		s.writeError(stream, reqTable.Id(), reqErr.Error())

		return
	}

	applyHeaders(httpReq.Header, reqTable)
	httpReq.Header.Del("Connection")
	httpReq.Header.Del("Transfer-Encoding")

	// Body length is unknown until the tunnel stream ends → chunked upstream.
	httpReq.ContentLength = -1

	resp, err := s.upstream.Do(httpReq)
	if err != nil {
		_ = bodyWriter.CloseWithError(err)
		s.writeError(stream, reqTable.Id(), err.Error())
		metrics.RequestsTotal.WithLabelValues(
			metrics.LabelEgress, string(reqTable.Method()), metrics.StatusLabel(http.StatusBadGateway),
		).Inc()

		return
	}

	defer resp.Body.Close()

	if !s.writeResponseHead(stream, reqTable.Id(), resp) {
		// Response could not start: abandon the request body.
		_ = bodyWriter.CloseWithError(errStreamAbortedBeforeHead)

		return
	}

	s.streamResponseBody(stream, reqTable.Id(), resp.Body)

	// Release the upstream request body: the pump ends on the final chunk or on the stream closing under it
	// (acceptStream's deferred Close).
	_ = bodyWriter.Close()

	metrics.RequestsTotal.WithLabelValues(
		metrics.LabelEgress, string(reqTable.Method()), metrics.StatusLabel(resp.StatusCode),
	).Inc()

	// A 503 from the local Ollama is its scheduler queue full ('server busy'); stamp it so the auto-occupation detector
	// keeps this node busy for a short window even when the CPU/GPU/ps heuristics read idle.
	s.noteBusy(resp.StatusCode)
}

// noteBusy records a local-Ollama 'server busy' signal (HTTP 503): it stamps lastBusy for the occupied detector and
// increments the OllamaBusy metric. Ollama's only 503 on the generate path is this error.
func (s *Server) noteBusy(statusCode int) {
	if statusCode != http.StatusServiceUnavailable {
		return
	}

	s.lastBusy.Store(time.Now().UnixNano())
	metrics.OllamaBusy.Inc()
}

// errStreamAbortedBeforeHead signals an upstream response that could not start; the request body is abandoned rather
// than fed to a dead pipe.
var errStreamAbortedBeforeHead = errors.New("stream closed before the response head")

// proxyGateway forwards one tunneled request to the configured OpenAI-compatible provider instead of the local Ollama.
// It mirrors proxyHTTP: the request body streams in as StreamChunk frames, the provider answer (already Ollama NDJSON)
// streams back as StreamChunk(direction=server→client) frames.
func (s *Server) proxyGateway(ctx context.Context, stream *quic.Stream, reqTable *tunnel.HttpRequest) {
	bodyReader, bodyWriter := io.Pipe()

	go s.pumpRequestBody(stream, bodyWriter)

	defer bodyWriter.Close()

	body, err := s.cfg.Gateway.Do(ctx, string(reqTable.Method()), string(reqTable.Path()), bodyReader)
	if err != nil {
		s.writeError(stream, reqTable.Id(), err.Error())

		return
	}

	defer body.Close()

	if !s.writeHead(stream, reqTable.Id(), http.StatusOK,
		http.Header{"Content-Type": []string{"application/x-ndjson"}}) {
		return
	}

	s.streamResponseBody(stream, reqTable.Id(), body)
}

// pumpRequestBody relays StreamChunk(direction=client→server) frames into the request-body pipe until the final one
// (then sends EOF to the upstream) or the pipe/stream breaks. It owns the stream's read side; response frames travel
// in the same byte stream and are ignored here.
func (s *Server) pumpRequestBody(stream *quic.Stream, bodyWriter *io.PipeWriter) {
	for {
		frame, err := framing.ReadFrame(stream)
		if err != nil {
			_ = bodyWriter.CloseWithError(err)

			return
		}

		msg := tunnelfb.ParseMessage(frame)

		chunk, ok := tunnelfb.StreamChunkPayloadOf(msg)
		if !ok {
			continue
		}

		if chunk.Direction() != tunnelfb.DirectionClientToServer {
			continue // response-side noise on the same stream: ignore
		}

		data := chunk.DataBytes()

		if len(data) > 0 {
			_, writeErr := bodyWriter.Write(data)
			if writeErr != nil {
				// The upstream stopped reading (early response or abort).
				_ = bodyWriter.CloseWithError(writeErr)

				return
			}
		}

		if chunk.IsFinal() {
			_ = bodyWriter.Close() // EOF for the upstream request body

			return
		}
	}
}

// applyHeaders copies tunneled Header entries into an http.Header.
func applyHeaders(dst http.Header, reqTable *tunnel.HttpRequest) {
	var header tunnel.Header

	for i := range reqTable.HeadersLength() {
		if reqTable.Headers(&header, i) {
			dst.Add(string(header.Key()), string(header.Value()))
		}
	}
}

func (s *Server) writeResponseHead(stream *quic.Stream, id uint64, resp *http.Response) bool {
	return s.writeHead(stream, id, resp.StatusCode, resp.Header)
}

// writeHead writes a response head with an explicit status and header set.
func (s *Server) writeHead(stream *quic.Stream, id uint64, status int, hdr http.Header) bool {
	headPayload := tunnelfb.BuildHTTPResponse(id, status, hdr, nil, false, false, s.CurrentLoad())

	err := framing.WriteFrame(stream, headPayload)
	if err != nil {
		return false
	}

	metrics.BytesTransferred.WithLabelValues(metrics.LabelEgress, metrics.DirOut).Add(float64(len(headPayload)))

	return true
}

// streamResponseBody forwards the upstream body as StreamChunk frames until EOF.
func (s *Server) streamResponseBody(stream *quic.Stream, id uint64, body io.Reader) {
	buf := transport.GetReadBuf()
	defer transport.PutReadBuf(buf)

	for {
		n, readErr := body.Read(*buf)

		if n > 0 {
			chunk := tunnelfb.BuildStreamChunk(id, (*buf)[:n], false, tunnelfb.DirectionServerToClient,
				tunnelfb.ZeroLoadInfo())

			err := framing.WriteFrame(stream, chunk)
			if err != nil {
				return
			}

			metrics.BytesTransferred.WithLabelValues(metrics.LabelEgress, metrics.DirOut).Add(float64(n))
		}

		if readErr == io.EOF {
			// Refresh the peer's load reading at stream end: the head carried the value at request start, so a long generation
			// would leave it stale.
			final := tunnelfb.BuildStreamChunk(id, nil, true, tunnelfb.DirectionServerToClient, s.CurrentLoad())
			_ = framing.WriteFrame(stream, final)

			return
		}

		if readErr != nil {
			slog.Warn("egress: read ollama body", "error", readErr)

			return
		}
	}
}

func (s *Server) handleWebSocket(stream *quic.Stream, reqTable *tunnel.HttpRequest) {
	metrics.WSUpgrades.WithLabelValues(metrics.LabelEgress, metrics.ResultAttempt).Inc()

	s.inflight.Add(1)
	defer s.inflight.Add(-1)

	upstream, dialErr := s.dialOllamaWebSocket(reqTable)
	if dialErr != nil {
		s.writeError(stream, reqTable.Id(), dialErr.Error())
		metrics.WSUpgrades.WithLabelValues(metrics.LabelEgress, metrics.ResultFail).Inc()

		return
	}

	defer upstream.Close()

	okHdr := tunnelfb.BuildHTTPResponse(
		reqTable.Id(),
		http.StatusSwitchingProtocols,
		http.Header{"Upgrade": []string{"websocket"}},
		nil,
		false,
		true,
		s.CurrentLoad(),
	)

	writeErr := framing.WriteFrame(stream, okHdr)
	if writeErr != nil {
		metrics.WSUpgrades.WithLabelValues(metrics.LabelEgress, metrics.ResultFail).Inc()

		return
	}

	metrics.WSUpgrades.WithLabelValues(metrics.LabelEgress, metrics.ResultOK).Inc()

	errCh := make(chan error, transport.WSPumpCount)

	// Both directions are owned here, exactly as in the ingress bridge: the first pump to finish tears the other down and
	// both are joined before returning, so no pump writes into a connection that is already closed.
	var pumps sync.WaitGroup
	pumps.Go(func() { pumpUpstreamToTunnel(reqTable.Id(), upstream, stream, errCh) })
	pumps.Go(func() { pumpTunnelToUpstream(reqTable.Id(), stream, upstream, errCh) })

	<-errCh //nolint:errcheck // first pump to finish tears the other down; the error is the trigger, not an outcome

	_ = upstream.Close()

	stream.CancelRead(tunnelfb.ErrWSBridgeClosed)
	stream.CancelWrite(tunnelfb.ErrWSBridgeClosed)

	pumps.Wait()
}

// wsForwardableHeaders collects handshake-relevant client headers (matching is case-insensitive: wire spellings differ
// from Go's canonical form).
func wsForwardableHeaders(reqTable *tunnel.HttpRequest) http.Header {
	const (
		wsHeaderProtocol   = "Sec-WebSocket-Protocol"
		wsHeaderKey        = "Sec-WebSocket-Key"
		wsHeaderValue      = "Sec-WebSocket-Version"
		wsHeaderExtensions = "Sec-WebSocket-Extensions"
	)

	allowed := []string{wsHeaderProtocol, wsHeaderKey, wsHeaderValue, wsHeaderExtensions}
	hdr := make(http.Header)

	var header tunnel.Header

	for i := range reqTable.HeadersLength() {
		if !reqTable.Headers(&header, i) {
			continue
		}

		key := string(header.Key())

		for _, want := range allowed {
			if strings.EqualFold(key, want) {
				hdr.Add(want, string(header.Value()))

				break
			}
		}
	}

	return hdr
}

// dialOllamaWebSocket upgrades to Ollama's WebSocket endpoint, forwarding only the handshake-relevant client headers.
func (s *Server) dialOllamaWebSocket(reqTable *tunnel.HttpRequest) (*websocket.Conn, error) {
	wsTarget := "ws" + strings.TrimPrefix(s.cfg.OllamaURL, "http") + string(reqTable.Path())

	cfg, err := websocket.NewConfig(wsTarget, "http://127.0.0.1")
	if err != nil {
		return nil, fmt.Errorf("build websocket config: %w", err)
	}

	for key, vals := range wsForwardableHeaders(reqTable) {
		for _, val := range vals {
			cfg.Header.Add(key, val)
		}
	}

	upstream, err := websocket.DialConfig(cfg)
	if err != nil {
		return nil, fmt.Errorf("dial ollama websocket: %w", err)
	}

	return upstream, nil
}

// pumpUpstreamToTunnel relays Ollama WebSocket frames into tunnel StreamChunks.
func pumpUpstreamToTunnel(id uint64, upstream *websocket.Conn, stream *quic.Stream, errCh chan<- error) {
	buf := transport.GetReadBuf()
	defer transport.PutReadBuf(buf)

	for {
		n, readErr := upstream.Read(*buf)

		if n > 0 {
			chunk := tunnelfb.BuildStreamChunk(id, (*buf)[:n], false, tunnelfb.DirectionServerToClient,
				tunnelfb.ZeroLoadInfo())

			writeErr := framing.WriteFrame(stream, chunk)
			if writeErr != nil {
				errCh <- writeErr

				return
			}
		}

		if readErr != nil {
			errCh <- readErr

			return
		}
	}
}

// pumpTunnelToUpstream relays tunnel StreamChunks into Ollama WebSocket frames.
func pumpTunnelToUpstream(_ uint64, stream *quic.Stream, upstream *websocket.Conn, errCh chan<- error) {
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
			_, writeErr := upstream.Write(data)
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

func (s *Server) writeError(stream *quic.Stream, id uint64, msg string) {
	payload := tunnelfb.BuildHTTPResponse(id, statusUpstreamError, nil, []byte(msg), true, false, s.CurrentLoad())

	writeErr := framing.WriteFrame(stream, payload)
	if writeErr != nil {
		slog.Warn("egress: write error frame", "id", id, "error", writeErr)
	}
}
