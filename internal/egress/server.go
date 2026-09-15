package egress

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	flatbuffers "github.com/google/flatbuffers/go"
	"github.com/quic-go/quic-go"
	"golang.org/x/net/websocket"

	"github.com/YuriyVodyasov/llm-router/internal/framing"
	"github.com/YuriyVodyasov/llm-router/internal/gateway"
	"github.com/YuriyVodyasov/llm-router/internal/gen/tunnel"
	"github.com/YuriyVodyasov/llm-router/internal/metrics"
	"github.com/YuriyVodyasov/llm-router/internal/mtls"
	"github.com/YuriyVodyasov/llm-router/internal/quicx"
	"github.com/YuriyVodyasov/llm-router/internal/tunnelfb"
)

const (
	ioBufferSize = 32 * 1024

	statusUpstreamError = http.StatusBadGateway
	statusUpstreamLabel = "502"

	// StreamChunk.direction values, see schema/tunnel.fbs.
	chunkDirectionClientToServer byte = 0
	chunkDirectionServerToClient byte = 1

	wsPumpCount = 2

	labelEgress   = "egress"
	dirOut        = "out"
	resultOK      = "ok"
	resultFail    = "fail"
	resultAttempt = "attempt"

	statusUnknownLabel = "unknown"
)

// readBufPool reuses the 32 KiB scratch buffers across response and
// WebSocket pumps.
//
//nolint:gochecknoglobals // package-level pool shared across all servers
var readBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, ioBufferSize)

		return &b
	},
}

// ControlStreamHandler processes inbound control (NodeState) streams.
// The handler must write the reply and close the stream.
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

	// Allow0RTT accepts 0-RTT early data (replayable within quic-go's
	// anti-replay window); set false when the segment cannot be trusted.
	Allow0RTT bool

	// Control handles cluster control streams; nil ignores them.
	Control ControlStreamHandler

	// Attach receives the built server after bind, for live-load announcements.
	Attach func(*Server)

	// Gateway, when non-nil, routes Ollama /api/generate and /api/chat to an
	// OpenAI-compatible provider instead of the local Ollama.
	Gateway *gateway.Handler
}

// Server carries the egress runtime: config plus live request accounting.
// Build one with Start.
type Server struct {
	cfg Config

	// upstream is the single HTTP client for the local Ollama, keeping its
	// keep-alive pool observable and tunable.
	upstream *http.Client

	// inflight feeds the load piggybacked on response frames.
	inflight atomic.Int64

	// handlers tracks active connections for the bounded shutdown grace.
	handlers sync.WaitGroup

	// sem bounds concurrent proxied streams; excess gets 503 fast.
	sem chan struct{}

	// lastBusy is the UnixNano of the most recent local-Ollama 503 ('server
	// busy'): it keeps the node marked busy when the heuristics read idle;
	// zero before any 503.
	lastBusy atomic.Int64
}

// saturatingInflight is the concurrency at which load_percent reaches 100.
const saturatingInflight = 8

// Run starts the egress, serves until ctx is canceled and returns after a
// bounded drain of in-flight handlers.
func Run(ctx context.Context, cfg Config) error {
	srv, listener, err := Start(cfg)
	if err != nil {
		return err
	}

	if cfg.Attach != nil {
		cfg.Attach(srv)
	}

	// joinMetrics keeps Run from returning while the metrics port is still
	// bound (a fast restart would race a second ListenAndServe onto it).
	metricsDone := joinMetrics(ctx, cfg.MetricsAddr)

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

	srv.upstream.CloseIdleConnections()

	// Closed last: quic-go's Listener.Close tears down accepted connections
	// too, so this must not happen while streams may still be draining.
	_ = listener.Close()

	return metricsDone(nil)
}

// upstreamHeaderTimeout bounds waiting for Ollama's response HEADERS: a hung
// Ollama fails the request, but cold model loads (headers arrive with the
// first generated chunk) may take minutes.
const upstreamHeaderTimeout = 2 * time.Minute

// acceptStopGrace bounds the accept loop unwind after the listener closes.
const acceptStopGrace = 3 * time.Second

// handlerGrace bounds waiting for in-flight requests; long generation
// streams are abandoned (interrupted streams do not resume).
const handlerGrace = 5 * time.Second

// metricsDrainGrace bounds the metrics server drain (same 2 s metrics.Serve uses).
const metricsDrainGrace = 2 * time.Second

// Start binds the QUIC listener (ephemeral ":0" supported) and returns the
// server; call Serve on the returned listener to accept.
func Start(cfg Config) (*Server, *quic.Listener, error) {
	srv := &Server{
		cfg: cfg,
		upstream: &http.Client{
			// No overall Timeout: Ollama generation streams indefinitely.
			// zero values mirror DefaultTransport; only the header bound is intentional
			Transport: &http.Transport{
				ResponseHeaderTimeout: upstreamHeaderTimeout,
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

// Serve accepts connections on ln until it fails; returning is normal on
// listener close.
func (s *Server) Serve(ctx context.Context, ln *quic.Listener) {
	for {
		conn, acceptErr := ln.Accept(ctx)
		if acceptErr != nil {
			slog.Warn("egress: accept stopped", "error", acceptErr)

			return
		}

		// Detach handler context: after shutdown starts, in-flight streams
		// must keep flowing until they end naturally (or are abandoned by
		// the process exit), not die with the accept loop's ctx.
		s.handlers.Go(func() {
			s.handleConn(context.WithoutCancel(ctx), conn)
		})
	}
}

func runMetricsServer(ctx context.Context, addr string) {
	err := metrics.Serve(ctx, addr)
	if err != nil {
		slog.Warn("metrics server", "error", err)
	}
}

// joinMetrics starts the metrics server (when addr is set) and returns a join
// bounded by metricsDrainGrace; a nil addr returns a pass-through join.
func joinMetrics(ctx context.Context, addr string) func(error) error {
	if addr == "" {
		return func(err error) error { return err }
	}

	done := make(chan struct{})

	go func() {
		runMetricsServer(ctx, addr)
		close(done)
	}()

	return func(err error) error {
		select {
		case <-done:
		case <-time.After(metricsDrainGrace):
			slog.Warn("egress: metrics server did not stop in time", "grace", metricsDrainGrace.String())
		}

		return err
	}
}

// CurrentLoad snapshots tunnel concurrency for announcements. Queue is
// structurally zero here (no admission queue), so zero is truthful, not stale.
func (s *Server) CurrentLoad() tunnelfb.LoadInfo {
	const percentScale = 100

	current := s.inflight.Load()
	if current <= 0 {
		return tunnelfb.LoadInfo{Percent: 0, Inflight: 0, Queue: 0}
	}

	percent := min(current*percentScale/saturatingInflight, percentScale)

	inflight := min(current, math.MaxUint32)

	return tunnelfb.LoadInfo{
		Percent:  uint8(percent),
		Inflight: uint32(inflight),
		Queue:    0,
	}
}

// LastBusy returns the most recent local-Ollama 'server busy' stamp, or the
// zero time when the egress never saw one.
func (s *Server) LastBusy() time.Time {
	nanosec := s.lastBusy.Load()
	if nanosec == 0 {
		return time.Time{}
	}

	return time.Unix(0, nanosec)
}

func (s *Server) handleConn(ctx context.Context, conn quicx.Connection) {
	defer func() { _ = conn.CloseWithError(0, "done") }()

	slog.Info("egress: new connection", "remote", conn.RemoteAddr().String())

	for {
		stream, err := conn.AcceptStream(ctx)
		if err != nil {
			return
		}

		metrics.ActiveStreams.WithLabelValues(labelEgress).Inc()

		go s.handleStream(ctx, conn.RemoteAddr().String(), stream)
	}
}

//nolint:funlen // dispatches control vs. data and enforces admission
func (s *Server) handleStream(ctx context.Context, remoteAddr string, stream *quic.Stream) {
	defer func() {
		metrics.ActiveStreams.WithLabelValues(labelEgress).Dec()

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

	case tunnel.PayloadNodeState:
		s.dispatchControl(ctx, remoteAddr, stream, msg)

		return

	case tunnel.PayloadNONE, tunnel.PayloadHttpResponse, tunnel.PayloadStreamChunk:
		slog.Warn("egress: unexpected payload type", "payload_type", msg.PayloadType())

		return
	}

	table := &flatbuffers.Table{}

	if !msg.Payload(table) {
		return
	}

	reqTable := new(tunnel.HttpRequest)
	reqTable.Init(table.Bytes, table.Pos)

	metrics.BytesTransferred.WithLabelValues(labelEgress, dirOut).Add(float64(len(frame)))

	if s.sem != nil {
		select {
		case s.sem <- struct{}{}:
			defer func() { <-s.sem }()
		default:
			s.writeError(stream, reqTable.Id(), "too many concurrent streams")
			metrics.RequestsTotal.WithLabelValues(
				labelEgress, string(reqTable.Method()), "503",
			).Inc()

			return
		}
	}

	if reqTable.IsWebsocket() {
		s.handleWebSocket(stream, reqTable)
		metrics.RequestDuration.WithLabelValues(labelEgress).Observe(time.Since(start).Seconds())

		return
	}

	s.inflight.Add(1)
	s.proxyHTTP(ctx, stream, reqTable)
	s.inflight.Add(-1)

	metrics.RequestDuration.WithLabelValues(labelEgress).Observe(time.Since(start).Seconds())
}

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

	// Pipe the client→server body chunks straight upstream: io.Pipe is
	// unbuffered, so flow control is one chunk — O(chunk) memory, never O(body).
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
		metrics.RequestsTotal.WithLabelValues(labelEgress, string(reqTable.Method()), statusUpstreamLabel).Inc()

		return
	}

	defer resp.Body.Close()

	if !s.writeResponseHead(stream, reqTable.Id(), resp) {
		_ = bodyWriter.CloseWithError(errStreamAbortedBeforeHead)

		return
	}

	s.streamResponseBody(stream, reqTable.Id(), resp.Body)

	// Release the body: the pump ends on the final chunk or the stream's
	// deferred Close.
	_ = bodyWriter.Close()

	metrics.RequestsTotal.WithLabelValues(labelEgress, string(reqTable.Method()), statusLabel(resp.StatusCode)).Inc()

	s.noteBusy(resp.StatusCode)
}

// noteBusy stamps lastBusy on Ollama's 503 (its scheduler queue is full, the
// only 503 on the generate path) and increments the OllamaBusy metric.
func (s *Server) noteBusy(statusCode int) {
	if statusCode != http.StatusServiceUnavailable {
		return
	}

	s.lastBusy.Store(time.Now().UnixNano())
	metrics.OllamaBusy.Inc()
}

var errStreamAbortedBeforeHead = errors.New("stream closed before the response head")

// proxyGateway mirrors proxyHTTP against an OpenAI-compatible provider; the
// provider answer (already Ollama NDJSON) streams back as server→client chunks.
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

// pumpRequestBody relays client→server chunks into the body pipe until the
// final one or the stream breaks; response frames on the same stream are ignored.
func (s *Server) pumpRequestBody(stream *quic.Stream, bodyWriter *io.PipeWriter) {
	for {
		frame, err := framing.ReadFrame(stream)
		if err != nil {
			_ = bodyWriter.CloseWithError(err)

			return
		}

		msg := tunnelfb.ParseMessage(frame)

		if msg.PayloadType() != tunnel.PayloadStreamChunk {
			continue
		}

		chunk := new(tunnel.StreamChunk)

		table := &flatbuffers.Table{}
		if !msg.Payload(table) {
			continue
		}

		chunk.Init(table.Bytes, table.Pos)

		if chunk.Direction() != chunkDirectionClientToServer {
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

func (s *Server) writeHead(stream *quic.Stream, id uint64, status int, hdr http.Header) bool {
	headPayload := tunnelfb.BuildHTTPResponse(id, status, hdr, nil, false, false, s.CurrentLoad())

	err := framing.WriteFrame(stream, headPayload)
	if err != nil {
		return false
	}

	metrics.BytesTransferred.WithLabelValues(labelEgress, dirOut).Add(float64(len(headPayload)))

	return true
}

func (s *Server) streamResponseBody(stream *quic.Stream, id uint64, body io.Reader) {
	buf, _ := readBufPool.Get().(*[]byte)
	defer readBufPool.Put(buf)

	for {
		n, readErr := body.Read(*buf)

		if n > 0 {
			chunk := tunnelfb.BuildStreamChunk(id, (*buf)[:n], false, chunkDirectionServerToClient,
				tunnelfb.LoadInfo{Percent: 0, Inflight: 0, Queue: 0})

			err := framing.WriteFrame(stream, chunk)
			if err != nil {
				return
			}

			metrics.BytesTransferred.WithLabelValues(labelEgress, dirOut).Add(float64(n))
		}

		if readErr == io.EOF {
			// Refresh the peer's load at stream end: the head carried the value
			// at request start, a long generation would leave it stale.
			final := tunnelfb.BuildStreamChunk(id, nil, true, chunkDirectionServerToClient, s.CurrentLoad())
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
	metrics.WSUpgrades.WithLabelValues(labelEgress, resultAttempt).Inc()

	s.inflight.Add(1)
	defer s.inflight.Add(-1)

	upstream, dialErr := s.dialOllamaWebSocket(reqTable)
	if dialErr != nil {
		s.writeError(stream, reqTable.Id(), dialErr.Error())
		metrics.WSUpgrades.WithLabelValues(labelEgress, resultFail).Inc()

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
		metrics.WSUpgrades.WithLabelValues(labelEgress, resultFail).Inc()

		return
	}

	metrics.WSUpgrades.WithLabelValues(labelEgress, resultOK).Inc()

	errCh := make(chan error, wsPumpCount)

	go pumpUpstreamToTunnel(reqTable.Id(), upstream, stream, errCh)
	go pumpTunnelToUpstream(reqTable.Id(), stream, upstream, errCh)

	<-errCh
}

// wsForwardableHeaders collects handshake-relevant client headers; matching
// is case-insensitive (Go canonical vs wire spellings differ).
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

func pumpUpstreamToTunnel(id uint64, upstream *websocket.Conn, stream *quic.Stream, errCh chan<- error) {
	buf, _ := readBufPool.Get().(*[]byte)
	defer readBufPool.Put(buf)

	for {
		n, readErr := upstream.Read(*buf)

		if n > 0 {
			chunk := tunnelfb.BuildStreamChunk(id, (*buf)[:n], false, chunkDirectionServerToClient,
				tunnelfb.LoadInfo{Percent: 0, Inflight: 0, Queue: 0})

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

func pumpTunnelToUpstream(_ uint64, stream *quic.Stream, upstream *websocket.Conn, errCh chan<- error) {
	for {
		frame, err := framing.ReadFrame(stream)
		if err != nil {
			errCh <- err

			return
		}

		msg := tunnelfb.ParseMessage(frame)

		if msg.PayloadType() != tunnel.PayloadStreamChunk {
			continue
		}

		chunk := new(tunnel.StreamChunk)
		table := &flatbuffers.Table{}

		if !msg.Payload(table) {
			continue
		}

		chunk.Init(table.Bytes, table.Pos)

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

func statusLabel(code int) string {
	if code >= 100 && code < 600 {
		return http.StatusText(code)
	}

	return statusUnknownLabel
}
