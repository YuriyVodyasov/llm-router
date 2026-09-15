package ingress

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	flatbuffers "github.com/google/flatbuffers/go"
	"github.com/quic-go/quic-go"
	"golang.org/x/net/websocket"

	"github.com/YuriyVodyasov/llm-router/internal/framing"
	"github.com/YuriyVodyasov/llm-router/internal/gen/tunnel"
	"github.com/YuriyVodyasov/llm-router/internal/membership"
	"github.com/YuriyVodyasov/llm-router/internal/metrics"
	"github.com/YuriyVodyasov/llm-router/internal/mtls"
	"github.com/YuriyVodyasov/llm-router/internal/quicx"
	"github.com/YuriyVodyasov/llm-router/internal/router"
	"github.com/YuriyVodyasov/llm-router/internal/store"
	"github.com/YuriyVodyasov/llm-router/internal/tunnelfb"
)

const (
	ioBufferSize = 32 * 1024

	probeCap    = 64 * 1024 // routing metadata probe prefix; longer bodies stream from here
	wsPumpCount = 2

	labelIngress  = "ingress"
	dirIn         = "in"
	dirOut        = "out"
	resultOK      = "ok"
	resultFail    = "fail"
	resultAttempt = "attempt"

	statusUnknown       = "unknown"
	statusUpstreamLabel = "502"

	chunkDirectionClientToServer byte = 0
	chunkDirectionServerToClient byte = 1

	httpReadHeaderTimeout = 10 * time.Second

	// httpIdleTimeout bounds idle connections (Slowloris protection).
	httpIdleTimeout = 2 * time.Minute

	// onDemandPullTimeout bounds one lazy model pull; large models may run long.
	onDemandPullTimeout = 30 * time.Minute

	// upstreamHeaderTimeout bounds waiting for the response HEADERS while
	// leaving the body unbounded: cold model loads may take minutes. The
	// owned Transport also gives this server its own keep-alive pool.
	upstreamHeaderTimeout = 2 * time.Minute

	tagsCacheTTL = 2 * time.Second

	tagsPath = "/api/tags"
	pullPath = "/api/pull"

	// MaxBodyDefault caps request bodies; over it streaming sends abort (413).
	// It is an abuse throttle (bytes × concurrency), not a wire limit.
	MaxBodyDefault int64 = 256 << 20 // 256 MiB
)

// probeBufPool reuses the bounded request-prefix buffers across requests.
//
//nolint:gochecknoglobals // package-level pool shared across all servers
var probeBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, probeCap)

		return &b
	},
}

func getProbeBuf() *[]byte {
	return probeBufPool.Get().(*[]byte) //nolint:forcetypeassert // pool.New always returns *[]byte
}

// readBufPool reuses the 32 KiB I/O scratch buffers across body and
// WebSocket pumps.
//
//nolint:gochecknoglobals // package-level pool shared across all servers
var readBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, ioBufferSize)

		return &b
	},
}

type Config struct {
	HTTPListen  string // e.g. ":11434"
	CertFile    string
	KeyFile     string
	CAFile      string
	ServerName  string // SNI / cert CN expected on egress
	EnableQlog  bool
	MetricsAddr string

	// EgressAddr enables legacy tunnel mode: every request goes to this
	// single egress. Empty EgressAddr switches to cluster routing mode.
	EgressAddr string

	// MaxBody caps a request body in bytes; 0 selects MaxBodyDefault.
	// An explicit Content-Length over the cap is rejected with 413; a
	// streamed body is cut mid-flight once bytes are in flight.
	MaxBody int64

	// PeerConns is the shared per-peer QUIC cache; nil builds a private cache.
	PeerConns *quicx.ConnCache

	// Router-mode providers; nil-safe (treated as empty) for legacy mode.
	LocalOllamaURL string
	SelfID         func() string
	SelfModels     func() []tunnelfb.ModelEntry
	Peers          func() []membership.Peer
	RoutingTable   func() *router.RoutingTable

	// ObservePeerLoad receives load piggybacked on remote responses.
	ObservePeerLoad func(peerID string, percent uint8, inflight, queue uint32)

	// RecordEvent is the routing-decision history hook; non-blocking, nil disables.
	RecordEvent func(e store.RouteEvent)
}

type server struct {
	cfg    Config
	peers  *quicx.ConnCache // shared with the control plane
	client *http.Client     // no timeout: generation streams indefinitely

	maxBody int64 // effective cap: cfg.MaxBody or MaxBodyDefault

	reqID atomic.Uint64

	tagsMu      sync.Mutex
	tagsBody    []byte
	tagsExpires time.Time

	// pullMu guards the single-flight table of lazy pulls: concurrent
	// requests missing the same model at the same target wait for one pull.
	pullMu      sync.Mutex
	pullFlights map[string]*pullFlight

	localBase *url.URL
}

func (s *server) nextReqID() uint64 {
	return s.reqID.Add(1)
}

func Run(ctx context.Context, cfg Config) error {
	srv, mux, err := newServer(cfg)
	if err != nil {
		return err
	}

	// joinMetrics waits for the metrics drain so a fast restart on the same
	// MetricsAddr does not race a second ListenAndServe onto it.
	metricsDone := joinMetrics(ctx, cfg.MetricsAddr)

	httpSrv := &http.Server{
		Addr:              cfg.HTTPListen,
		Handler:           mux,
		ReadHeaderTimeout: httpReadHeaderTimeout,
		IdleTimeout:       httpIdleTimeout,
		// WriteTimeout is left 0 on purpose: a generation streams
		// indefinitely, so a write deadline would abort long responses.
	}

	mode := "router"
	if cfg.EgressAddr != "" {
		mode = "legacy egress " + cfg.EgressAddr
	}

	slog.Info("ingress: HTTP listening", "addr", cfg.HTTPListen, "mode", mode)

	serveErrs := make(chan error, 1)
	go func() {
		serveErrs <- httpSrv.ListenAndServe()
	}()

	select {
	case err := <-serveErrs:
		return serveResult(err)
	case <-ctx.Done():
		// WithoutCancel: rootCtx is already canceled here, but the drain
		// needs its own live budget.
		dctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), httpDrainTimeout)
		defer cancel()

		// Drain local HTTP first (each in-flight request holds its tunnel
		// stream), then release pooled upstream and peer connections.
		shutdownErr := httpSrv.Shutdown(dctx)

		srv.client.CloseIdleConnections()
		srv.peers.CloseAll()

		return metricsDone(errors.Join(serveResult(<-serveErrs), shutdownErr))
	}
}

// joinMetrics starts the metrics server when addr is set and returns a join
// that bounds its drain by metricsDrainGrace; a nil addr passes through.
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
			slog.Warn("ingress: metrics server did not stop in time", "grace", metricsDrainGrace.String())
		}

		return err
	}
}

// httpDrainTimeout bounds the graceful drain of local HTTP requests after
// the serving context is canceled.
const httpDrainTimeout = 10 * time.Second

// metricsDrainGrace bounds waiting for the metrics server to drain after the
// serving context is canceled; it is the same 2 s drain metrics.Serve uses
// internally, so a clean shutdown returns well within it.
const metricsDrainGrace = 2 * time.Second

// serveResult maps the expected clean-shutdown error to nil.
func serveResult(err error) error {
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}

	return err
}

// New returns the root HTTP handler without binding any port; exported so
// tests and embeddings can serve it on their own listener.
func New(cfg Config) (http.Handler, error) {
	// No metrics server here; Run owns that via joinMetrics.
	_, mux, err := newServer(cfg)
	if err != nil {
		return nil, err
	}

	return mux, nil
}

func newServer(cfg Config) (*server, *http.ServeMux, error) {
	peers := cfg.PeerConns
	if peers == nil {
		var err error

		peers, err = newPrivatePeerCache(cfg)
		if err != nil {
			return nil, nil, err
		}
	}

	var localBase *url.URL

	if cfg.LocalOllamaURL != "" {
		parsed, parseErr := url.Parse(cfg.LocalOllamaURL)
		if parseErr != nil {
			return nil, nil, fmt.Errorf("parse local Ollama URL: %w", parseErr)
		}

		localBase = parsed
	}

	maxBody := MaxBodyDefault
	if cfg.MaxBody > 0 {
		maxBody = cfg.MaxBody
	}

	srv := &server{
		cfg:     cfg,
		maxBody: maxBody,
		peers:   peers,
		client: &http.Client{
			// No overall Timeout: generation streams indefinitely.
			// zero values mirror DefaultTransport; only the header bound is intentional
			Transport: &http.Transport{
				ResponseHeaderTimeout: upstreamHeaderTimeout,
			},
		},
		reqID:       atomic.Uint64{},
		tagsMu:      sync.Mutex{},
		tagsBody:    nil,
		tagsExpires: time.Time{},
		pullMu:      sync.Mutex{},
		pullFlights: make(map[string]*pullFlight),
		localBase:   localBase,
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/", srv.handleHTTP)

	return srv, mux, nil
}

// newPrivatePeerCache loads the ingress client mTLS and builds a private
// per-peer connection cache with tunnel metrics wired. Only used when the
// composition root did not inject a shared control/data-plane cache.
func newPrivatePeerCache(cfg Config) (*quicx.ConnCache, error) {
	tlsConf, err := mtls.LoadMTLSConfig("client", cfg.CertFile, cfg.KeyFile, cfg.CAFile, cfg.ServerName)
	if err != nil {
		return nil, fmt.Errorf("load mTLS config: %w", err)
	}

	peers := quicx.NewConnCache(tlsConf, cfg.EnableQlog)

	peers.OnDial = func(fail bool) {
		result := resultOK

		if fail {
			result = resultFail
		}

		metrics.PeerDials.WithLabelValues(result).Inc()
	}

	peers.OnDrop = metrics.ConnDrops.Inc

	return peers, nil
}

func runMetricsServer(ctx context.Context, addr string) {
	err := metrics.Serve(ctx, addr)
	if err != nil {
		slog.Warn("metrics server", "error", err)
	}
}

func (s *server) handleHTTP(w http.ResponseWriter, r *http.Request) {
	start := time.Now()

	probeBuf := getProbeBuf()

	body, complete, ok := s.readBodyPrefix(w, r, *probeBuf)
	if !ok {
		probeBufPool.Put(probeBuf)

		return
	}

	defer probeBufPool.Put(probeBuf)

	if r.Method == http.MethodGet && r.URL.Path == tagsPath && s.cfg.EgressAddr == "" {
		s.serveAggregatedTags(w)

		return
	}

	decision, model := s.decide(r, body)
	metrics.RouteDecisions.WithLabelValues(decision.Reason).Inc()

	s.recordEvent(decision, model)

	switch decision.Action {
	case router.ActionLocal:
		s.proxyLocal(w, r, body, complete, start)

	case router.ActionRemote:
		s.forwardWithFailover(w, r, body, complete, decision, start)

	case router.ActionReject:
		writeOllamaError(w, http.StatusServiceUnavailable, "all cluster peers are busy")
	}
}

func (s *server) decide(r *http.Request, prefix []byte) (router.Decision, string) {
	reqView := router.ParseRequest(r.Method, r.URL.Path, prefix)

	if s.cfg.EgressAddr != "" {
		return router.Decision{
			Action:   router.ActionRemote,
			PeerID:   s.cfg.EgressAddr,
			PeerAddr: s.cfg.EgressAddr,
			Reason:   "legacy-egress",
		}, reqView.Model
	}

	var (
		peers []membership.Peer
		self  router.SelfView
	)

	if s.cfg.SelfID != nil {
		self.ID = s.cfg.SelfID()
	}

	if s.cfg.Peers != nil {
		peers = s.cfg.Peers()
	}

	if s.cfg.SelfModels != nil {
		self.Models = s.cfg.SelfModels()
	}

	var table *router.RoutingTable
	if s.cfg.RoutingTable != nil {
		table = s.cfg.RoutingTable()
	}

	return router.DecideWithTable(table, peers, self, reqView, time.Now()), reqView.Model
}

// recordEvent logs a routing decision; non-model endpoints (tags, version,
// health) stay out of the history.
func (s *server) recordEvent(decision router.Decision, model string) {
	if s.cfg.RecordEvent == nil || model == "" {
		return
	}

	target := "local"
	if decision.Action == router.ActionRemote {
		target = decision.PeerID
	}

	s.cfg.RecordEvent(store.RouteEvent{
		ID:     0, // assigned by the store's AUTOINCREMENT
		Time:   time.Now(),
		Action: decision.Action.String(),
		Reason: decision.Reason,
		Model:  model,
		Target: target,
	})
}

// forwardWithFailover sends the request to the peer over QUIC, failing over
// to a re-send while the body is byte-identical: dial failures replay a
// fully buffered body; a byte consumed mid-stream cannot be re-sent and
// surfaces as an error.
func (s *server) forwardWithFailover(
	w http.ResponseWriter,
	r *http.Request,
	bodyPrefix []byte,
	bodyComplete bool,
	decision router.Decision,
	start time.Time,
) {
	conn, dialErr := s.peers.Get(r.Context(), decision.PeerAddr)
	if dialErr == nil {
		done, replayable := s.forwardOverStream(w, r, bodyPrefix, bodyComplete, conn,
			decision.PeerAddr, decision.PeerID, true)
		if done {
			metrics.RoutePeers.WithLabelValues(decision.Reason).Inc()

			return
		}

		s.peers.Drop(decision.PeerAddr)

		if !replayable {
			writeOllamaError(w, http.StatusBadGateway, "peer lost the request: "+decision.PeerAddr)
			metrics.RequestsTotal.WithLabelValues(labelIngress, r.Method, statusUpstreamLabel).Inc()

			return
		}
	} else {
		slog.Warn("ingress: peer unreachable", "peer", decision.PeerID, "error", dialErr)
	}

	// Replaying means re-sending the body, only possible when fully buffered.
	if !bodyComplete {
		writeOllamaError(w, http.StatusBadGateway, "peer unreachable: "+decision.PeerAddr)
		metrics.RequestsTotal.WithLabelValues(labelIngress, r.Method, statusUpstreamLabel).Inc()

		return
	}

	if s.cfg.LocalOllamaURL == "" {
		writeOllamaError(w, http.StatusBadGateway, "peer unreachable: "+decision.PeerAddr)
		metrics.RequestsTotal.WithLabelValues(labelIngress, r.Method, statusUpstreamLabel).Inc()

		return
	}

	metrics.RouteDecisions.WithLabelValues("failover-local").Inc()
	s.proxyLocal(w, r, bodyPrefix, bodyComplete, start)
}

// readBodyPrefix reads up to len(buf) (= probeCap) request bytes and reports
// whether the whole body fit in buf. A body explicitly declared over the cap
// is rejected with 413 before any byte is read.
func (s *server) readBodyPrefix(w http.ResponseWriter, r *http.Request, buf []byte) ([]byte, bool, bool) {
	// Pre-check the declared length before consuming the stream.
	if r.ContentLength > s.maxBody {
		s.writeBodyTooLarge(w, r)

		return nil, false, false
	}

	n, err := io.ReadFull(r.Body, buf)

	// Body ended inside the buffer (io.EOF / io.ErrUnexpectedEOF): buf holds
	// it whole.
	complete := errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF)

	if err != nil && !complete {
		writeOllamaError(w, http.StatusBadRequest, "read body: "+err.Error())

		return nil, false, false
	}

	return buf[:n], complete, true
}

// forwardOverStream runs the tunneled exchange on the given connection. It
// reports done (a response was written — the caller owes the client nothing)
// and replayable (no request-body byte reached the tunnel, so the caller may
// re-send the fully buffered body).
func (s *server) forwardOverStream(
	w http.ResponseWriter,
	r *http.Request,
	bodyPrefix []byte,
	bodyComplete bool,
	conn quicx.Connection,
	peerAddr string,
	peerID string,
	allowAutoPull bool,
) (bool, bool) {
	start := time.Now()
	id := s.nextReqID()

	isWS := isWebSocketRequest(r)

	stream, streamErr := conn.OpenStreamSync(r.Context())
	if streamErr != nil {
		slog.Warn("ingress: open stream", "error", streamErr)

		return false, true // nothing written — replayable
	}

	metrics.ActiveStreams.WithLabelValues(labelIngress).Inc()

	defer func() {
		metrics.ActiveStreams.WithLabelValues(labelIngress).Dec()

		_ = stream.Close()
	}()

	frameErr := s.sendRequestFrame(stream, r, id, isWS)
	if frameErr != nil {
		slog.Warn("ingress: send request frame", "error", frameErr)

		return false, true // head not written — replayable
	}

	if isWS {
		handleWSClient(w, r, stream, id)
		observeDuration(start)

		return true, false // WS handler owns its error reporting
	}

	pump, sendFailed := s.sendRequestBodyFrames(stream, id, bodyPrefix, bodyComplete, r)
	if sendFailed {
		return false, true
	}

	head, headOK := readResponseHead(stream)
	if !headOK || head.msgType != tunnel.PayloadHttpResponse {
		return s.respondStreamFailure(w, r, pump, bodyComplete, peerAddr)
	}

	s.observeLoadFor(peerID, head.resp)

	if handled := s.finishRemoteExchange(w, r, bodyPrefix, bodyComplete, stream, peerAddr,
		peerID, start, head.resp, allowAutoPull); handled {
		return true, false
	}

	return s.respondStreamFailure(w, r, pump, bodyComplete, peerAddr)
}

// sendRequestBodyFrames forwards a fully buffered body as one final chunk,
// or hands a too-large body to the streaming pump. It reports whether the
// write failed (nothing reached the peer — replayable).
func (s *server) sendRequestBodyFrames(
	stream *quic.Stream,
	id uint64,
	bodyPrefix []byte,
	bodyComplete bool,
	r *http.Request,
) (*bodyPump, bool) {
	if bodyComplete {
		chunk := tunnelfb.BuildStreamChunk(id, bodyPrefix, true, chunkDirectionClientToServer,
			tunnelfb.LoadInfo{Percent: 0, Inflight: 0, Queue: 0})

		writeErr := framing.WriteFrame(stream, chunk)
		if writeErr != nil {
			slog.Warn("ingress: send request body", "error", writeErr)

			return nil, true
		}

		metrics.BytesTransferred.WithLabelValues(labelIngress, dirOut).Add(float64(len(bodyPrefix)))

		return nil, false
	}

	return s.startBodyPump(stream, id, bodyPrefix, r.Body), false
}

// respondStreamFailure classifies a lost exchange: an over-cap body aborts
// with 413, zero forwarded body bytes stays replayable, anything else is a
// 502 (the body is gone and cannot be re-sent).
func (s *server) respondStreamFailure(
	w http.ResponseWriter,
	r *http.Request,
	pump *bodyPump,
	bodyComplete bool,
	peerAddr string,
) (bool, bool) {
	if pump != nil && pump.over.Load() {
		s.writeBodyTooLarge(w, r)

		return true, false
	}

	if bodyComplete || (pump != nil && pump.sent.Load() == 0) {
		return false, true // replayable — nothing or nothing but the head reached the peer
	}

	writeOllamaError(w, http.StatusBadGateway, "peer lost the request: "+peerAddr)
	metrics.RequestsTotal.WithLabelValues(labelIngress, r.Method, statusUpstreamLabel).Inc()

	return true, false
}

// bodyPump forwards a streaming (not fully buffered) request body to the
// tunnel as client→server StreamChunk frames until EOF, then a final frame.
// It runs concurrently with the response read (quic.Stream supports
// simultaneous reads and writes).
type bodyPump struct {
	stream *quic.Stream
	id     uint64
	prefix []byte
	rest   io.Reader

	sent atomic.Int64 // bytes forwarded; zero keeps the failover window open
	over atomic.Bool  // the body outgrew maxBody — request aborted
}

// startBodyPump forwards prefix then rest to the tunnel in 32 KiB chunks
// while the caller reads the response concurrently.
func (s *server) startBodyPump(stream *quic.Stream, id uint64, prefix []byte, rest io.Reader) *bodyPump {
	pump := &bodyPump{
		stream: stream,
		id:     id,
		prefix: prefix,
		rest:   rest,
		sent:   atomic.Int64{},
		over:   atomic.Bool{},
	}

	go pump.run(s.maxBody)

	return pump
}

// run pumps the body into the tunnel, applying the -max-body cap; when the
// cap is crossed the stream is aborted in both directions.
func (p *bodyPump) run(maxBody int64) {
	buf, _ := readBufPool.Get().(*[]byte)
	defer readBufPool.Put(buf)

	if len(p.prefix) > 0 {
		chunk := tunnelfb.BuildStreamChunk(p.id, p.prefix, false, chunkDirectionClientToServer,
			tunnelfb.LoadInfo{Percent: 0, Inflight: 0, Queue: 0})

		prefixErr := framing.WriteFrame(p.stream, chunk)
		if prefixErr != nil {
			return
		}

		p.sent.Add(int64(len(p.prefix)))
		metrics.BytesTransferred.WithLabelValues(labelIngress, dirOut).Add(float64(len(p.prefix)))
	}

	for {
		n, readErr := p.rest.Read(*buf)

		if n > 0 {
			if p.sent.Load()+int64(n) > maxBody {
				p.over.Store(true)

				// Abort both directions so the peer's pump unblocks and the
				// 413 surfaces before anything is written to the client.
				p.stream.CancelRead(streamErrBodyTooLarge)
				p.stream.CancelWrite(streamErrBodyTooLarge)

				return
			}

			chunk := tunnelfb.BuildStreamChunk(p.id, (*buf)[:n], false, chunkDirectionClientToServer,
				tunnelfb.LoadInfo{Percent: 0, Inflight: 0, Queue: 0})

			chunkErr := framing.WriteFrame(p.stream, chunk)
			if chunkErr != nil {
				return
			}

			p.sent.Add(int64(n))
			metrics.BytesTransferred.WithLabelValues(labelIngress, dirOut).Add(float64(n))
		}

		if readErr != nil {
			break
		}
	}

	final := tunnelfb.BuildStreamChunk(p.id, nil, true, chunkDirectionClientToServer,
		tunnelfb.LoadInfo{Percent: 0, Inflight: 0, Queue: 0})
	_ = framing.WriteFrame(p.stream, final)
}

func (s *server) writeBodyTooLarge(w http.ResponseWriter, r *http.Request) {
	metrics.RequestsTotal.WithLabelValues(labelIngress, r.Method, statusLabel(http.StatusRequestEntityTooLarge)).Inc()

	slog.Warn("ingress: body exceeds the configured maximum",
		"method", r.Method, "path", r.URL.Path, "max_bytes", s.maxBody)

	writeOllamaError(w, http.StatusRequestEntityTooLarge,
		fmt.Sprintf("request body exceeds the maximum of %d bytes", s.maxBody))
}

// finishRemoteExchange decides the fate of a received response head: a
// fixable model-not-found is pulled and replayed, anything else streams to
// the client. The error body (which travels as chunk frames) is collected
// before the decision — nothing has reached the client yet.
func (s *server) finishRemoteExchange(
	w http.ResponseWriter,
	r *http.Request,
	bodyPrefix []byte,
	bodyComplete bool,
	stream *quic.Stream,
	peerAddr string,
	peerID string,
	start time.Time,
	resp *tunnel.HttpResponse,
	allowAutoPull bool,
) bool {
	if allowAutoPull && resp.Status() == http.StatusNotFound {
		errorBody, complete := readErrorBody(stream)
		if errorBody == nil && !complete {
			return false // transport failure, nothing written — caller may fail over
		}

		// A fully buffered, fixable 404: pull at the peer and replay once.
		// Replay needs the whole body, which only bodyComplete guarantees.
		if complete && bodyComplete &&
			missingModelResponse(http.StatusNotFound, errorBody) &&
			s.pullAndRetryPeer(w, r, bodyPrefix, peerAddr, start, peerID) {
			return true
		}

		// Not fixable (or too large to buffer fully, or streamed): forward
		// verbatim. The buffered prefix goes out first and relayBody
		// continues the frames still sitting on the stream.
		status := writeResponseHead(w, resp)

		_, _ = w.Write(errorBody)

		s.relayBody(w, r, stream, start, status, resp, peerID)

		return true
	}

	status := writeResponseHead(w, resp)
	s.relayBody(w, r, stream, start, status, resp, peerID)

	return true
}

// pullAndRetryPeer runs the lazy pull for this request's model at the peer
// and replays the request once on a fresh stream; it reports whether the
// replay happened (on failure the caller still owes the client the original
// 404, which streams out through the normal path).
func (s *server) pullAndRetryPeer(
	w http.ResponseWriter,
	r *http.Request,
	bodyPrefix []byte,
	peerAddr string,
	start time.Time,
	peerID string,
) bool {
	_ = start

	model := autoPullCandidate(r, bodyPrefix)
	if model == "" {
		return false
	}

	slog.Info("ingress: peer misses model, pulling on demand", "peer", peerID, "model", model)

	pullCtx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), onDemandPullTimeout)
	defer cancel()

	pullErr := s.ensureModel(pullCtx, peerAddr, model)
	if pullErr != nil {
		slog.Warn("ingress: auto-pull at peer failed", "model", model, "peer", peerAddr, "error", pullErr)

		return false
	}

	conn, dialErr := s.peers.Get(pullCtx, peerAddr)
	if dialErr != nil {
		slog.Warn("ingress: reconnect after auto-pull", "peer", peerAddr, "error", dialErr)

		return false
	}

	// The replay re-uses the fully buffered body (the caller only reaches
	// this path when bodyComplete is true).
	done, _ := s.forwardOverStream(w, r, bodyPrefix, true, conn, peerAddr, peerID, false)

	return done
}

// sendRequestFrame serializes the request head and writes it to the tunnel;
// the body streams separately as direction-0 StreamChunks.
func (s *server) sendRequestFrame(
	stream *quic.Stream,
	r *http.Request,
	id uint64,
	isWS bool,
) error {
	payload := tunnelfb.BuildHTTPRequest(id, r, isWS)

	err := framing.WriteFrame(stream, payload)
	if err != nil {
		return fmt.Errorf("write frame: %w", err)
	}

	return nil
}

func (s *server) relayBody(
	w http.ResponseWriter,
	r *http.Request,
	stream *quic.Stream,
	start time.Time,
	status int,
	resp *tunnel.HttpResponse,
	peerID string,
) {
	if bodyBytes := resp.BodyBytes(); len(bodyBytes) > 0 {
		_, _ = w.Write(bodyBytes)
		flushClient(w)

		if resp.IsFinal() {
			finishRequest(r, start, status)

			return
		}
	}

	s.streamChunks(w, stream, peerID)
	finishRequest(r, start, status)
}

type responseHead struct {
	msgType tunnel.Payload
	resp    *tunnel.HttpResponse
}

func readResponseHead(stream *quic.Stream) (responseHead, bool) {
	var zero responseHead

	frame, err := framing.ReadFrame(stream)
	if err != nil {
		slog.Warn("ingress: read response head", "error", err)

		return zero, false
	}

	msg := tunnelfb.ParseMessage(frame)

	table := &flatbuffers.Table{}
	if !msg.Payload(table) {
		return zero, false
	}

	resp := new(tunnel.HttpResponse)
	resp.Init(table.Bytes, table.Pos)

	return responseHead{msgType: msg.PayloadType(), resp: resp}, true
}

func writeResponseHead(w http.ResponseWriter, resp *tunnel.HttpResponse) int {
	for i := range resp.HeadersLength() {
		var header tunnel.Header

		if resp.Headers(&header, i) {
			w.Header().Add(string(header.Key()), string(header.Value()))
		}
	}

	// Ensure streaming works for NDJSON
	w.Header().Set("X-Accel-Buffering", "no")

	status := int(resp.Status())
	w.WriteHeader(status)
	flushClient(w)

	return status
}

// errBadLocalURL marks an unparseable LocalOllamaURL.
var errBadLocalURL = errors.New("bad local ollama url")

// streamErrBodyTooLarge aborts a tunnel stream whose body outgrew the
// -max-body cap; it surfaces as a 413 when the response has not started yet.
// The application range starts at 0x100 per RFC 9000 §20.2.
const streamErrBodyTooLarge quic.StreamErrorCode = 0x100

// buildLocalRequest mirrors the client request onto the local Ollama base
// URL. A fully buffered body gets a correct Content-Length; a streaming body
// is the already-read prefix plus the live client stream (chunked upstream).
func (s *server) buildLocalRequest(r *http.Request, bodyPrefix []byte, bodyComplete bool) (*http.Request, error) {
	base := s.localBase
	if base == nil {
		parsed, parseErr := url.Parse(s.cfg.LocalOllamaURL)
		if parseErr != nil {
			return nil, fmt.Errorf("%w: %w", errBadLocalURL, parseErr)
		}

		base = parsed
	}

	target := *base
	target.Path = strings.TrimSuffix(target.Path, "/") + r.URL.Path
	target.RawQuery = r.URL.RawQuery

	var reader io.Reader = bytes.NewReader(bodyPrefix)

	if !bodyComplete {
		// Body outgrew the probe buffer: stream the prefix then the live
		// client body; length is unknown, so the request goes chunked.
		reader = io.MultiReader(bytes.NewReader(bodyPrefix), r.Body)
	}

	upstream, reqErr := http.NewRequestWithContext(
		r.Context(),
		r.Method,
		target.String(),
		reader,
	)
	if reqErr != nil {
		return nil, fmt.Errorf("build request: %w", reqErr)
	}

	if !bodyComplete {
		// Length is unknown until the client finishes: force chunked instead
		// of NewRequest's ContentLength=0 empty-body ambiguity.
		upstream.ContentLength = -1
	}

	copyHeaders(upstream.Header, r.Header)
	upstream.Header.Del("Connection")
	upstream.Header.Del("Transfer-Encoding")

	return upstream, nil
}

// proxyLocal forwards the request to the local Ollama with incremental
// flushing so NDJSON streams arrive live. A model-not-found triggers one
// lazy pull and a single retry (only while the body is fully buffered).
func (s *server) proxyLocal(w http.ResponseWriter, r *http.Request, bodyPrefix []byte,
	bodyComplete bool, start time.Time,
) {
	s.proxyLocalAttempt(w, r, bodyPrefix, bodyComplete, start, true)
}

func (s *server) proxyLocalAttempt(
	w http.ResponseWriter,
	r *http.Request,
	bodyPrefix []byte,
	bodyComplete bool,
	start time.Time,
	allowAutoPull bool,
) {
	upstream, buildErr := s.buildLocalRequest(r, bodyPrefix, bodyComplete)
	switch {
	case errors.Is(buildErr, errBadLocalURL):
		writeOllamaError(w, http.StatusInternalServerError, "bad local ollama url: "+buildErr.Error())

		return
	case buildErr != nil:
		writeOllamaError(w, http.StatusBadGateway, "build local request: "+buildErr.Error())

		return
	}

	//nolint:gosec // target constructed from the configured base URL
	resp, doErr := s.client.Do(upstream)
	if doErr != nil {
		writeOllamaError(w, http.StatusBadGateway, "local ollama unreachable: "+doErr.Error())
		finishRequest(r, start, http.StatusBadGateway)

		return
	}

	defer resp.Body.Close()

	// Error replies are small: buffer them so a fixable 404 can be retried
	// after an on-demand pull (successes keep streaming untouched).
	if resp.StatusCode >= http.StatusBadRequest {
		s.writeLocalErrorWithAutoPull(w, r, bodyPrefix, bodyComplete, start, resp, allowAutoPull)

		return
	}

	copyHeaders(w.Header(), resp.Header)
	w.Header().Set("X-Accel-Buffering", "no")

	w.WriteHeader(resp.StatusCode)

	buf, _ := readBufPool.Get().(*[]byte)
	defer readBufPool.Put(buf)

	for {
		n, readErr := resp.Body.Read(*buf)

		if n > 0 {
			_, _ = w.Write((*buf)[:n])
			flushClient(w)
		}

		if readErr != nil {
			break
		}
	}

	finishRequest(r, start, resp.StatusCode)
}

// writeLocalErrorWithAutoPick buffers an upstream error reply: a fixable
// model-not-found with auto-pull allowed pulls the model and replays once,
// otherwise the buffered error is forwarded verbatim.
func (s *server) writeLocalErrorWithAutoPull(
	w http.ResponseWriter,
	r *http.Request,
	bodyPrefix []byte,
	bodyComplete bool,
	start time.Time,
	resp *http.Response,
	allowAutoPull bool,
) {
	errorBody, _ := io.ReadAll(io.LimitReader(resp.Body, framing.MaxMessageSize))

	// The retry replays the whole request, so it needs the fully buffered body.
	if allowAutoPull && bodyComplete && missingModelResponse(resp.StatusCode, errorBody) &&
		s.pullAndRetryLocal(w, r, bodyPrefix, start) {
		return
	}

	copyHeaders(w.Header(), resp.Header)
	w.WriteHeader(resp.StatusCode)

	_, _ = w.Write(errorBody)
	flushClient(w)

	finishRequest(r, start, resp.StatusCode)
}

// pullAndRetryLocal runs the lazy pull for this request's model at the local
// Ollama and replays the request once; it reports whether the retry happened
// (on failure the caller still owes the client the buffered error).
func (s *server) pullAndRetryLocal(w http.ResponseWriter, r *http.Request, bodyPrefix []byte, start time.Time) bool {
	model := autoPullCandidate(r, bodyPrefix)
	if model == "" {
		return false
	}

	slog.Info("ingress: local Ollama misses model, pulling on demand", "model", model)

	pullCtx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), onDemandPullTimeout)
	defer cancel()

	pullErr := s.ensureModel(pullCtx, pullTargetLocal, model)
	if pullErr != nil {
		slog.Warn("ingress: auto-pull failed", "model", model, "error", pullErr)

		return false
	}

	s.proxyLocalAttempt(w, r, bodyPrefix, true, start, false)

	return true
}

// copyHeaders replaces dst with src's headers (dst is always a fresh header at
// every call site, so replace == Add here, but without per-value slice
// re-growth and per-string copies).
func copyHeaders(dst, src http.Header) {
	for key, vals := range src {
		dst[key] = append([]string(nil), vals...)
	}
}

// writeOllamaError answers in Ollama's error envelope so clients parse it
// like a native failure.
func writeOllamaError(w http.ResponseWriter, status int, msg string) {
	w.Header().Set("Content-Type", "application/json")

	w.WriteHeader(status)

	encodeErr := json.NewEncoder(w).Encode(map[string]string{"error": msg})
	if encodeErr != nil {
		slog.Warn("ingress: encode error body", "error", encodeErr)
	}
}

func (s *server) streamChunks(w http.ResponseWriter, stream *quic.Stream, peerID string) {
	for {
		frame, err := framing.ReadFrame(stream)
		if err != nil {
			if !errors.Is(err, io.EOF) {
				slog.Warn("ingress: stream read", "error", err)
			}

			return
		}

		msg := tunnelfb.ParseMessage(frame)

		switch msg.PayloadType() {
		case tunnel.PayloadStreamChunk:
			if !s.writeStreamChunk(w, msg, peerID) {
				return
			}

		case tunnel.PayloadHttpResponse:
			// trailing final response — ignore body already streamed
			return

		case tunnel.PayloadNONE, tunnel.PayloadHttpRequest, tunnel.PayloadNodeState:
			continue
		}
	}
}

func (s *server) writeStreamChunk(w http.ResponseWriter, msg *tunnel.Message, peerID string) bool {
	chunk := new(tunnel.StreamChunk)

	table := &flatbuffers.Table{}
	if !msg.Payload(table) {
		return true
	}

	chunk.Init(table.Bytes, table.Pos)

	data := chunk.DataBytes()

	if len(data) > 0 {
		_, _ = w.Write(data)
		metrics.BytesTransferred.WithLabelValues(labelIngress, dirIn).Add(float64(len(data)))
		flushClient(w)
	}

	if chunk.IsFinal() {
		// The final frame of a stream carries the egress's refreshed load
		// (mid-stream update): surface it to the peer table right away.
		s.observeChunkLoad(peerID, chunk)

		return false
	}

	return true
}

func handleWSClient(w http.ResponseWriter, r *http.Request, stream *quic.Stream, id uint64) {
	metrics.WSUpgrades.WithLabelValues(labelIngress, resultAttempt).Inc()

	if !waitForUpgrade(w, stream) {
		return
	}

	serveWSBridge(w, r, stream, id)
}

func waitForUpgrade(w http.ResponseWriter, stream *quic.Stream) bool {
	frame, err := framing.ReadFrame(stream)
	if err != nil {
		writeOllamaError(w, http.StatusBadGateway, "ws upgrade failed: "+err.Error())
		metrics.WSUpgrades.WithLabelValues(labelIngress, resultFail).Inc()

		return false
	}

	msg := tunnelfb.ParseMessage(frame)
	if msg.PayloadType() != tunnel.PayloadHttpResponse {
		writeOllamaError(w, http.StatusBadGateway, "unexpected upgrade response")
		metrics.WSUpgrades.WithLabelValues(labelIngress, resultFail).Inc()

		return false
	}

	table := &flatbuffers.Table{}
	if !msg.Payload(table) {
		writeOllamaError(w, http.StatusBadGateway, "bad upgrade payload")

		return false
	}

	resp := new(tunnel.HttpResponse)
	resp.Init(table.Bytes, table.Pos)

	if resp.Status() != http.StatusSwitchingProtocols {
		writeOllamaError(w, int(resp.Status()), "upgrade rejected")
		metrics.WSUpgrades.WithLabelValues(labelIngress, resultFail).Inc()

		return false
	}

	return true
}

// serveWSBridge hijacks the client connection and bridges it with the tunnel.
func serveWSBridge(w http.ResponseWriter, r *http.Request, stream *quic.Stream, id uint64) {
	server := websocket.Server{Handler: func(clientConn *websocket.Conn) {
		defer clientConn.Close()

		metrics.WSUpgrades.WithLabelValues(labelIngress, resultOK).Inc()

		errCh := make(chan error, wsPumpCount)

		go pumpClientToTunnel(id, clientConn, stream, errCh)
		go pumpTunnelToClient(stream, clientConn, errCh)

		<-errCh
	}}

	server.ServeHTTP(w, r)
}

func pumpClientToTunnel(id uint64, clientConn *websocket.Conn, stream *quic.Stream, errCh chan<- error) {
	buf, _ := readBufPool.Get().(*[]byte)
	defer readBufPool.Put(buf)

	for {
		n, readErr := clientConn.Read(*buf)

		if n > 0 {
			chunk := tunnelfb.BuildStreamChunk(id, (*buf)[:n], false, chunkDirectionClientToServer,
				tunnelfb.LoadInfo{Percent: 0, Inflight: 0, Queue: 0})

			writeErr := framing.WriteFrame(stream, chunk)
			if writeErr != nil {
				errCh <- writeErr

				return
			}
		}

		if readErr != nil {
			final := tunnelfb.BuildStreamChunk(id, nil, true, chunkDirectionClientToServer,
				tunnelfb.LoadInfo{Percent: 0, Inflight: 0, Queue: 0})
			_ = framing.WriteFrame(stream, final)

			errCh <- readErr

			return
		}
	}
}

func pumpTunnelToClient(stream *quic.Stream, clientConn *websocket.Conn, errCh chan<- error) {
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

func finishRequest(r *http.Request, start time.Time, status int) {
	metrics.RequestsTotal.WithLabelValues(labelIngress, r.Method, statusLabel(status)).Inc()
	observeDuration(start)
}

func observeDuration(start time.Time) {
	metrics.RequestDuration.WithLabelValues(labelIngress).Observe(time.Since(start).Seconds())
}

func flushClient(w http.ResponseWriter) {
	if flusher, ok := w.(http.Flusher); ok {
		flusher.Flush()
	}
}

func statusLabel(code int) string {
	if s := http.StatusText(code); s != "" {
		return s
	}

	return statusUnknown
}

// observeLoadFor forwards piggybacked egress load to the local peer table.
func (s *server) observeLoadFor(peerID string, resp *tunnel.HttpResponse) {
	if s.cfg.ObservePeerLoad == nil || peerID == "" {
		return
	}

	s.cfg.ObservePeerLoad(peerID, resp.LoadPercent(), resp.Inflight(), resp.Queue())
}

// observeChunkLoad forwards piggybacked egress load carried on the final
// StreamChunk frame of a response stream to the local peer table.
func (s *server) observeChunkLoad(peerID string, chunk *tunnel.StreamChunk) {
	if s.cfg.ObservePeerLoad == nil || peerID == "" {
		return
	}

	load := tunnelfb.StreamChunkLoadOf(chunk)

	s.cfg.ObservePeerLoad(peerID, load.Percent, load.Inflight, load.Queue)
}

// serveAggregatedTags answers /api/tags with the cluster-wide model list
// (self + synced peers), cached for tagsCacheTTL.
func (s *server) serveAggregatedTags(w http.ResponseWriter) {
	body, ok := s.cachedTags()
	if !ok {
		writeOllamaError(w, http.StatusBadGateway, "model registry unavailable")

		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)

	_, writeErr := w.Write(body)
	if writeErr != nil {
		slog.Warn("ingress: write tags", "error", writeErr)
	}
}

func (s *server) cachedTags() ([]byte, bool) {
	s.tagsMu.Lock()

	if s.tagsBody != nil && time.Now().Before(s.tagsExpires) {
		body := s.tagsBody

		s.tagsMu.Unlock()

		return body, true
	}

	s.tagsMu.Unlock()

	self := []tunnelfb.ModelEntry{}
	if s.cfg.SelfModels != nil {
		self = s.cfg.SelfModels()
	}

	var peers []membership.Peer
	if s.cfg.Peers != nil {
		peers = s.cfg.Peers()
	}

	payload := struct {
		Models []tagEntry `json:"models"`
	}{Models: toTagEntries(router.AggregateModels(self, peers))}

	body, err := json.Marshal(payload)
	if err != nil {
		slog.Warn("ingress: marshal tags", "error", err)

		return nil, false
	}

	s.tagsMu.Lock()
	s.tagsBody = body
	s.tagsExpires = time.Now().Add(tagsCacheTTL)
	s.tagsMu.Unlock()

	return body, true
}

type tagEntry struct {
	Name  string `json:"name"`
	Model string `json:"model"`
	Size  uint64 `json:"size"`
}

func toTagEntries(models []tunnelfb.ModelEntry) []tagEntry {
	out := make([]tagEntry, 0, len(models))
	for _, m := range models {
		out = append(out, tagEntry{Name: m.Name, Model: m.Name, Size: m.Size})
	}

	return out
}
