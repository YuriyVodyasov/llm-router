// Package ingress implements the ingress role: the HTTP server that accepts client requests and tunnels them to the
// egress (legacy single-egress mode) or to cluster peers (router mode).
package ingress

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/textproto"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/quic-go/quic-go"

	"github.com/YuriyVodyasov/llm-router/internal/framing"
	"github.com/YuriyVodyasov/llm-router/internal/gen/tunnel"
	"github.com/YuriyVodyasov/llm-router/internal/ingress/tags"
	"github.com/YuriyVodyasov/llm-router/internal/membership"
	"github.com/YuriyVodyasov/llm-router/internal/metrics"
	"github.com/YuriyVodyasov/llm-router/internal/quicx"
	"github.com/YuriyVodyasov/llm-router/internal/router"
	"github.com/YuriyVodyasov/llm-router/internal/store"
	"github.com/YuriyVodyasov/llm-router/internal/transport"
	"github.com/YuriyVodyasov/llm-router/internal/tunnelfb"
)

// Tunnel transport constants.
const (
	// probeCap bounds the request-body prefix buffered for routing metadata; larger bodies stream through from the first
	// probeCap bytes. Shares its value with console.consoleMaxBody — different semantics (routing probe vs. form bodies)
	// — so keep them separate.
	probeCap = 64 * 1024

	// httpReadHeaderTimeout bounds request-header reads on the ingress listener (ingress-specific; the auxiliary servers
	// share httpsrv.ReadHeaderTimeout).
	httpReadHeaderTimeout = 10 * time.Second

	tagsPath = "/api/tags"

	// MaxBodyDefault caps request bodies; beyond it streaming sends are aborted (413). An abuse throttle, not a wire
	// limit — bodies stream, so the bound is bytes × concurrency, not a single frame.
	MaxBodyDefault int64 = 256 << 20 // 256 MiB
)

// errEmptyLocalURL marks a missing LocalOllamaURL: the URL is parsed once at construction, so an empty base means the
// operator left it unset — fail clearly.
var errEmptyLocalURL = errors.New("local ollama url is empty")

// probeBufPool reuses the bounded request-prefix buffers (probeCap bytes) across requests; the full body is no longer
// buffered per request.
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

type Config struct {
	HTTPListen  string // e.g. ":11434"
	CertFile    string
	KeyFile     string
	CAFile      string
	ServerName  string // SNI / cert CN expected on egress
	EnableQlog  bool
	MetricsAddr string

	// OnListening, when non-nil, is called once the HTTP and metrics listeners are bound, with the bound address of each
	// (kind "http"/"metrics").
	OnListening func(kind, addr string)

	// EgressAddr enables legacy tunnel mode: every request goes to this single egress. Empty EgressAddr switches to
	// cluster routing mode.
	EgressAddr string

	// MaxBody caps a request body in bytes; 0 selects MaxBodyDefault. An explicit (Content-Length) case is rejected with
	// 413 before any data is forwarded; a streamed body is cut mid-flight.
	MaxBody int64

	// PeerConns is the shared per-peer QUIC connection cache: the cluster control plane and the ingress data plane use
	// the same one. nil builds a private cache from the cert flags (legacy tunnel mode).
	PeerConns *quicx.ConnCache

	// Router-mode providers; nil-safe (treated as empty) for legacy mode.
	LocalOllamaURL string
	SelfID         func() string
	SelfModels     func() []tunnelfb.ModelEntry
	Peers          func() []membership.Peer
	RoutingTable   func() *router.RoutingTable

	// ObservePeerLoad receives load piggybacked on remote responses.
	ObservePeerLoad func(peerID string, percent uint8, inflight, queue uint32)

	// RecordEvent receives a routing decision for the console's history log. It is only called for requests that carried
	// a routable model, and is non-blocking from the request's perspective (nil disables recording).
	RecordEvent func(e store.RouteEvent)
}

type server struct {
	cfg    Config
	peers  *quicx.ConnCache // one QUIC connection per peer (shared with the control plane)
	client *http.Client     // local Ollama proxy, no timeout: generation streams indefinitely

	maxBody int64 // effective cap: cfg.MaxBody or MaxBodyDefault

	reqID atomic.Uint64

	// tags aggregates the cluster model list for /api/tags; nil in legacy mode.
	tags *tags.Cache

	// pullMu guards the single-flight table of lazy model pulls: concurrent requests missing the same model at the same
	// target wait for one pull.
	pullMu      sync.Mutex
	pullFlights map[string]*pullFlight

	localBase *url.URL
}

// SelfModels implements tags.Source.
func (s *server) SelfModels() []tunnelfb.ModelEntry {
	if s.cfg.SelfModels == nil {
		return nil
	}

	return s.cfg.SelfModels()
}

// Peers implements tags.Source.
func (s *server) Peers() []membership.Peer {
	if s.cfg.Peers == nil {
		return nil
	}

	return s.cfg.Peers()
}

// nextReqID returns a process-wide monotonically increasing tunnel request id.
func (s *server) nextReqID() uint64 {
	return s.reqID.Add(1)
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
		s.proxyLocalAttempt(w, r, body, complete, start, true)

	case router.ActionRemote:
		s.forwardWithFailover(w, r, body, complete, decision, start)

	case router.ActionReject:
		writeOllamaError(w, http.StatusServiceUnavailable, "all cluster peers are busy")
	}
}

// decide resolves the destination in both modes. It returns the decision and the request's model (empty when none was
// parsed).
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

// recordEvent logs a routing decision to the configured store callback. Only requests that carried a routable model
// are recorded, so non-model endpoints (tags, version, health) stay out of the history.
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

// forwardWithFailover sends the request to the chosen peer over QUIC. The failover window closes with the first
// forwarded body byte / byte-identical replay needs the fully buffered body (TODO.md «тел >16 МиБ», step 5).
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
		result := s.forwardOverStream(w, r, bodyPrefix, bodyComplete, conn,
			decision.PeerAddr, decision.PeerID, true)
		if result.done {
			metrics.RoutePeers.WithLabelValues(decision.Reason).Inc()

			return
		}

		s.peers.Drop(decision.PeerAddr)

		if !result.replayable {
			writeOllamaError(w, http.StatusBadGateway, "peer lost the request: "+decision.PeerAddr)
			finishRequest(r, start, http.StatusBadGateway)

			return
		}
	} else {
		slog.Warn("ingress: peer unreachable", "peer", decision.PeerID, "error", dialErr)
	}

	// Replaying means re-sending the body: only a fully buffered one can be re-sent. A streamed (or still-streaming) body
	// is gone.
	if !bodyComplete {
		writeOllamaError(w, http.StatusBadGateway, "peer unreachable: "+decision.PeerAddr)
		finishRequest(r, start, http.StatusBadGateway)

		return
	}

	if s.cfg.LocalOllamaURL == "" {
		writeOllamaError(w, http.StatusBadGateway, "peer unreachable: "+decision.PeerAddr)
		finishRequest(r, start, http.StatusBadGateway)

		return
	}

	metrics.RouteDecisions.WithLabelValues("failover-local").Inc()
	s.proxyLocalAttempt(w, r, bodyPrefix, bodyComplete, start, true)
}

// readBodyPrefix reads up to len(buf) (= probeCap) request bytes and reports whether the whole body fit in buf. A body
// explicitly declared over the cap is rejected with 413 before any byte is read.
func (s *server) readBodyPrefix(w http.ResponseWriter, r *http.Request, buf []byte) ([]byte, bool, bool) {
	// Pre-check the declared length before consuming the stream.
	if r.ContentLength > s.maxBody {
		s.writeBodyTooLarge(w, r)

		return nil, false, false
	}

	n, err := io.ReadFull(r.Body, buf)

	// The body ended inside the buffer (io.EOF on zero bytes, io.ErrUnexpectedEOF on a short-but-non-empty read): buf
	// holds it whole.
	complete := errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF)

	if err != nil && !complete {
		writeOllamaError(w, http.StatusBadRequest, "read body: "+err.Error())

		return nil, false, false
	}

	return buf[:n], complete, true
}

// exchangeResult reports the fate of a lost tunnel exchange: done means a response was written; replayable means no
// request-body byte reached the tunnel (the caller may fail over and re-send the fully buffered body).
type exchangeResult struct {
	done       bool
	replayable bool
}

// forwardOverStream runs the tunneled exchange on the given connection and reports done / replayable.
func (s *server) forwardOverStream(
	w http.ResponseWriter,
	r *http.Request,
	bodyPrefix []byte,
	bodyComplete bool,
	conn quicx.Conn,
	peerAddr string,
	peerID string,
	allowAutoPull bool,
) exchangeResult {
	start := time.Now()
	id := s.nextReqID()

	isWS := isWebSocketRequest(r)

	stream, streamErr := conn.OpenStreamSync(r.Context())
	if streamErr != nil {
		slog.Warn("ingress: open stream", "error", streamErr)

		return exchangeResult{done: false, replayable: true} // nothing written — replayable
	}

	metrics.ActiveStreams.WithLabelValues(metrics.LabelIngress).Inc()

	defer func() {
		metrics.ActiveStreams.WithLabelValues(metrics.LabelIngress).Dec()

		_ = stream.Close()
	}()

	frameErr := s.sendRequestFrame(stream, r, id, isWS)
	if frameErr != nil {
		slog.Warn("ingress: send request frame", "error", frameErr)

		return exchangeResult{done: false, replayable: true} // head not written — replayable
	}

	if isWS {
		handleWSClient(w, r, stream, id)
		observeDuration(start)

		return exchangeResult{done: true, replayable: false} // WS handler owns its error reporting
	}

	// Body framing.
	pump, sendFailed := s.sendRequestBodyFrames(stream, id, bodyPrefix, bodyComplete, r)
	if sendFailed {
		return exchangeResult{done: false, replayable: true}
	}

	head, headOK := readResponseHead(stream)
	if !headOK {
		return s.respondStreamFailure(w, r, start, pump, bodyComplete, peerAddr)
	}

	s.observeLoadFor(peerID, head)

	if handled := s.finishRemoteExchange(w, r, bodyPrefix, bodyComplete, stream, peerAddr,
		peerID, start, head, allowAutoPull); handled {
		return exchangeResult{done: true, replayable: false}
	}

	return s.respondStreamFailure(w, r, start, pump, bodyComplete, peerAddr)
}

// sendRequestBodyFrames forwards the buffered body as a single final chunk, or hands a too-large body to the streaming
// pump. It reports whether the body frame write failed (nothing reached the peer — replayable).
func (s *server) sendRequestBodyFrames(
	stream *quic.Stream,
	id uint64,
	bodyPrefix []byte,
	bodyComplete bool,
	r *http.Request,
) (*bodyPump, bool) {
	if bodyComplete {
		// Fully buffered body: forward it as one final chunk, then wait for the response — failover semantics identical to
		// the v1 whole-body frame write.
		chunk := tunnelfb.ClientChunk(id, bodyPrefix, true)

		writeErr := framing.WriteFrame(stream, chunk)
		if writeErr != nil {
			slog.Warn("ingress: send request body", "error", writeErr)

			return nil, true
		}

		metrics.BytesTransferred.WithLabelValues(metrics.LabelIngress, metrics.DirOut).Add(float64(len(bodyPrefix)))

		return nil, false
	}

	return s.startBodyPump(stream, id, bodyPrefix, r.Body), false
}

// respondStreamFailure classifies a lost tunnel exchange: an over-cap body aborts with 413, a reply with zero
// forwarded body bytes stays replayable, anything else is a 502 (the request body is gone and cannot be re-sent).
func (s *server) respondStreamFailure(
	w http.ResponseWriter,
	r *http.Request,
	start time.Time,
	pump *bodyPump,
	bodyComplete bool,
	peerAddr string,
) exchangeResult {
	if pump != nil && pump.over.Load() {
		s.writeBodyTooLarge(w, r)

		return exchangeResult{done: true, replayable: false}
	}

	if bodyComplete || (pump != nil && pump.sent.Load() == 0) {
		return exchangeResult{done: false, replayable: true} // nothing or nothing but the head reached the peer
	}

	writeOllamaError(w, http.StatusBadGateway, "peer lost the request: "+peerAddr)
	finishRequest(r, start, http.StatusBadGateway)

	return exchangeResult{done: true, replayable: false}
}

// bodyPump forwards a streaming (not fully buffered) request body to the tunnel as
// StreamChunk(direction=client→server) frames until EOF, then a final frame. It runs concurrently with the response
// read: *quic.Stream supports simultaneous reads and writes.
type bodyPump struct {
	stream *quic.Stream
	id     uint64
	prefix []byte
	rest   io.Reader

	sent atomic.Int64 // request-body bytes forwarded; zero keeps the
	// failover window open (no byte reached the peer)
	over atomic.Bool // the body outgrew maxBody — request aborted
}

// startBodyPump forwards prefix then rest to the tunnel in 32 KiB chunks; the caller reads the response concurrently.
// prefix is a view into the caller's pooled probe buffer, which handleHTTP returns to probeBufPool the moment it
// unwinds — that reuse can land while this goroutine is still running, so the prefix must be copied out of the pool.
func (s *server) startBodyPump(stream *quic.Stream, id uint64, prefix []byte, rest io.Reader) *bodyPump {
	owned := make([]byte, len(prefix))
	copy(owned, prefix)

	pump := &bodyPump{
		stream: stream,
		id:     id,
		prefix: owned,
		rest:   rest,
		sent:   atomic.Int64{},
		over:   atomic.Bool{},
	}

	go pump.run(s.maxBody)

	return pump
}

// run pumps the body into the tunnel, applying the -max-body cap while doing so: when the cap is crossed the stream is
// aborted in both directions.
func (p *bodyPump) run(maxBody int64) {
	buf := transport.GetReadBuf()
	defer transport.PutReadBuf(buf)

	if len(p.prefix) > 0 {
		chunk := tunnelfb.ClientChunk(p.id, p.prefix, false)

		prefixErr := framing.WriteFrame(p.stream, chunk)
		if prefixErr != nil {
			return
		}

		p.sent.Add(int64(len(p.prefix)))
		metrics.BytesTransferred.WithLabelValues(metrics.LabelIngress, metrics.DirOut).Add(float64(len(p.prefix)))
	}

	for {
		n, readErr := p.rest.Read(*buf)

		if n > 0 {
			if p.sent.Load()+int64(n) > maxBody {
				p.over.Store(true)

				// Abort the stream in both directions: the peer's pump unblocks and our pending response read fails with the
				// error, surfacing as a 413 while nothing is written yet.
				p.stream.CancelRead(tunnelfb.ErrBodyTooLarge)
				p.stream.CancelWrite(tunnelfb.ErrBodyTooLarge)

				return
			}

			chunk := tunnelfb.ClientChunk(p.id, (*buf)[:n], false)

			chunkErr := framing.WriteFrame(p.stream, chunk)
			if chunkErr != nil {
				return
			}

			p.sent.Add(int64(n))
			metrics.BytesTransferred.WithLabelValues(metrics.LabelIngress, metrics.DirOut).Add(float64(n))
		}

		if readErr != nil {
			break
		}
	}

	final := tunnelfb.ClientChunk(p.id, nil, true)
	_ = framing.WriteFrame(p.stream, final)
}

// writeBodyTooLarge answers 413 in the Ollama error envelope for an over-cap body and bumps the matching metrics.
func (s *server) writeBodyTooLarge(w http.ResponseWriter, r *http.Request) {
	metrics.RequestsTotal.WithLabelValues(
		metrics.LabelIngress, r.Method, metrics.StatusLabel(http.StatusRequestEntityTooLarge),
	).Inc()

	slog.Warn("ingress: body exceeds the configured maximum",
		"method", r.Method, "path", r.URL.Path, "max_bytes", s.maxBody)

	writeOllamaError(w, http.StatusRequestEntityTooLarge,
		fmt.Sprintf("request body exceeds the maximum of %d bytes", s.maxBody))
}

// finishRemoteExchange decides the fate of a received response head: a fixable model-not-found is pulled and replayed
// in place, anything else streams to the client normally. Error bodies travel as chunks after the head, so they are
// collected before the decision.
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

		// A fully buffered, fixable 404: pull at the peer and replay once. Replay needs the whole body, which only
		// bodyComplete guarantees.
		if complete && bodyComplete &&
			missingModelResponse(http.StatusNotFound, errorBody) &&
			s.pullAndRetryPeer(w, r, bodyPrefix, peerAddr, peerID) {
			return true
		}

		// Not fixable (or too large to buffer fully, or streamed): forward verbatim. The buffered prefix goes out first and
		// relayBody continues the frames still sitting on the stream.
		status := writeResponseHead(w, resp)

		_, _ = w.Write(errorBody)

		s.relayBody(w, r, stream, start, status, resp, peerID)

		return true
	}

	status := writeResponseHead(w, resp)
	s.relayBody(w, r, stream, start, status, resp, peerID)

	return true
}

// sendRequestFrame serializes the request head (body streams separately as direction-0 StreamChunks) and writes it to
// the tunnel.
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

// relayBody streams inline body plus chunks to the client and records metrics.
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
		writeAndFlush(w, bodyBytes)

		if resp.IsFinal() {
			finishRequest(r, start, status)

			return
		}
	}

	if !s.streamChunks(w, stream, peerID) {
		abortTruncatedResponse(r, start, status)
	}

	finishRequest(r, start, status)
}

// abortTruncatedResponse ends the client response abruptly when the relayed body stopped before its end (peer closed
// the tunnel without its final frame, or the local Ollama died mid-answer): returning normally would let net/http
// complete the framing, so the client would take a truncated body as a whole answer. http.ErrAbortHandler makes the
// server drop the connection without completing the message instead.
func abortTruncatedResponse(r *http.Request, start time.Time, status int) {
	slog.Warn("ingress: response body cut short",
		"method", r.Method, "path", r.URL.Path, "status", status)

	finishRequest(r, start, status)

	panic(http.ErrAbortHandler)
}

func readResponseHead(stream *quic.Stream) (*tunnel.HttpResponse, bool) {
	frame, err := framing.ReadFrame(stream)
	if err != nil {
		slog.Warn("ingress: read response head", "error", err)

		return nil, false
	}

	return tunnelfb.HTTPResponsePayloadOf(tunnelfb.ParseMessage(frame))
}

// writeResponseHead copies the response head to the client and commits the status code.
func writeResponseHead(w http.ResponseWriter, resp *tunnel.HttpResponse) int {
	src := make(http.Header, resp.HeadersLength())

	for i := range resp.HeadersLength() {
		var header tunnel.Header

		if resp.Headers(&header, i) {
			src.Add(string(header.Key()), string(header.Value()))
		}
	}

	copyResponseHeaders(w.Header(), src)

	// Ensure streaming works for NDJSON
	w.Header().Set("X-Accel-Buffering", "no")

	status := int(resp.Status())
	w.WriteHeader(status)
	flushClient(w)

	return status
}

// buildLocalRequest mirrors the client request onto the configured local Ollama base URL. A fully buffered body is
// sent from memory with a correct Content-Length; a streaming body is forwarded as the already-read prefix followed by
// the live client stream (chunked upstream).
func (s *server) buildLocalRequest(r *http.Request, bodyPrefix []byte, bodyComplete bool) (*http.Request, error) {
	// newServer parses LocalOllamaURL once at construction (fails fast on error); localBase is nil only when the URL is
	// empty.
	base := s.localBase
	if base == nil {
		return nil, errEmptyLocalURL
	}

	target := *base
	// Join the path with the client's *escaped* form: r.URL.Path is already decoded, so "%2e%2e" would become a literal
	// ".." (and "%2F" a real segment separator) before the request reaches the local Ollama. RawPath is the escaping hint
	// that keeps URL.String() faithful to what the client sent.
	target.Path = strings.TrimSuffix(base.Path, "/") + r.URL.Path
	target.RawPath = strings.TrimSuffix(base.EscapedPath(), "/") + r.URL.EscapedPath()
	target.RawQuery = r.URL.RawQuery

	var reader io.Reader = bytes.NewReader(bodyPrefix)

	if !bodyComplete {
		// The body outgrew the probe buffer: stream the buffered prefix then the client body; length is unknown, so the
		// request goes chunked.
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
		// Streamed bodies: length is unknown until the client finishes, so force chunked instead of NewRequest's
		// ContentLength=0 empty-body ambiguity.
		upstream.ContentLength = -1
	}

	copyHeaders(upstream.Header, r.Header)
	upstream.Header.Del("Connection")
	upstream.Header.Del("Transfer-Encoding")

	return upstream, nil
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
	if buildErr != nil {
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

	// Error replies are small: buffer them so a fixable 404 can be retried after an on-demand pull (successes keep
	// streaming untouched).
	if resp.StatusCode >= http.StatusBadRequest {
		s.writeLocalErrorWithAutoPull(w, r, bodyPrefix, bodyComplete, start, resp, allowAutoPull)

		return
	}

	copyResponseHeaders(w.Header(), resp.Header)
	w.Header().Set("X-Accel-Buffering", "no")

	w.WriteHeader(resp.StatusCode)

	if !relayLocalBody(w, resp.Body) {
		abortTruncatedResponse(r, start, resp.StatusCode)
	}

	finishRequest(r, start, resp.StatusCode)
}

// relayLocalBody copies the local Ollama response body to the client with an incremental flush after every read, so
// NDJSON streams arrive live; it reports whether the body ended cleanly (io.EOF) rather than being cut short.
func relayLocalBody(w http.ResponseWriter, body io.Reader) bool {
	buf := transport.GetReadBuf()
	defer transport.PutReadBuf(buf)

	_, err := io.CopyBuffer(&flushWriter{w}, body, *buf)

	return err == nil
}

// writeLocalErrorWithAutoPull buffers an upstream error reply; when it is a fixable model-not-found and auto-pull is
// allowed, the model is pulled and the request replayed once — otherwise the buffered error is forwarded verbatim.
func (s *server) writeLocalErrorWithAutoPull(
	w http.ResponseWriter,
	r *http.Request,
	bodyPrefix []byte,
	bodyComplete bool,
	start time.Time,
	resp *http.Response,
	allowAutoPull bool,
) {
	errorBody, readErr := io.ReadAll(io.LimitReader(resp.Body, maxErrorBodyBytes))

	// Hitting the size cap ends the reader with io.EOF, so a non-EOF error here means the local Ollama died while
	// answering: what is buffered is all the client will ever get of that reply.
	cut := readErr != nil && !errors.Is(readErr, io.EOF)

	// The retry replays the whole request, so it needs the fully buffered body; a streamed body was consumed by the
	// failed attempt.
	if allowAutoPull && bodyComplete && missingModelResponse(resp.StatusCode, errorBody) &&
		s.pullAndRetryLocal(w, r, bodyPrefix, start) {
		return
	}

	copyResponseHeaders(w.Header(), resp.Header)
	w.WriteHeader(resp.StatusCode)

	writeAndFlush(w, errorBody)

	if cut {
		abortTruncatedResponse(r, start, resp.StatusCode)
	}

	finishRequest(r, start, resp.StatusCode)
}

// copyHeaders replaces dst with src's headers (dst is always a fresh header at every call site, so replace == Add
// here).
func copyHeaders(dst, src http.Header) {
	for key, vals := range src {
		dst[key] = append([]string(nil), vals...)
	}
}

// copyResponseHeaders fills dst with the end-to-end headers of src, the way an intermediary must: connection-specific
// fields of RFC 9110 §7.6.1 (and the ones the upstream's own Connection header names) stay on their hop.
// Content-Length is kept — it is what makes a short body detectable.
func copyResponseHeaders(dst, src http.Header) {
	// The connection-specific fields of RFC 9110 §7.6.1: each describes one socket-to-socket hop and must not be relayed
	// across an intermediary.
	hopByHop := [...]string{
		"Connection",
		"Keep-Alive",
		"Proxy-Authenticate",
		"Proxy-Authorization",
		"Te",
		"Trailer",
		"Transfer-Encoding",
		"Upgrade",
	}

	dropped := make(map[string]struct{}, len(hopByHop)+1)

	for _, name := range hopByHop {
		dropped[name] = struct{}{}
	}

	// RFC 9110 §7.6.1: the Connection field names further per-hop fields.
	for name := range strings.SplitSeq(src.Get("Connection"), ",") {
		if name = textproto.TrimString(name); name != "" {
			dropped[textproto.CanonicalMIMEHeaderKey(name)] = struct{}{}
		}
	}

	for key, vals := range src {
		if _, hop := dropped[textproto.CanonicalMIMEHeaderKey(key)]; hop {
			continue
		}

		dst[key] = append([]string(nil), vals...)
	}
}

// writeOllamaError answers in Ollama's error envelope so clients parse it like a native failure.
func writeOllamaError(w http.ResponseWriter, status int, msg string) {
	w.Header().Set("Content-Type", "application/json")

	w.WriteHeader(status)

	encodeErr := json.NewEncoder(w).Encode(map[string]string{"error": msg})
	if encodeErr != nil {
		slog.Warn("ingress: encode error body", "error", encodeErr)
	}
}

// streamChunks relays StreamChunk frames to the client until the final one; it reports whether that final frame
// arrived. Any other end of the stream is a body cut short — the peer started a response it never finished.
func (s *server) streamChunks(w http.ResponseWriter, stream *quic.Stream, peerID string) bool {
	for {
		frame, err := framing.ReadFrame(stream)
		if err != nil {
			if !errors.Is(err, io.EOF) {
				slog.Warn("ingress: stream read", "error", err)
			}

			return false
		}

		msg := tunnelfb.ParseMessage(frame)

		switch msg.PayloadType() {
		case tunnel.PayloadStreamChunk:
			if !s.writeStreamChunk(w, msg, peerID) {
				return true
			}

		case tunnel.PayloadHttpResponse:
			// trailing final response — ignore body already streamed
			return true

		case tunnel.PayloadNONE, tunnel.PayloadHttpRequest, tunnel.PayloadNodeState:
			continue
		}
	}
}

func (s *server) writeStreamChunk(w http.ResponseWriter, msg *tunnel.Message, peerID string) bool {
	chunk, ok := tunnelfb.StreamChunkPayloadOf(msg)
	if !ok {
		return true
	}

	data := chunk.DataBytes()

	if len(data) > 0 {
		metrics.BytesTransferred.WithLabelValues(metrics.LabelIngress, metrics.DirIn).Add(float64(len(data)))
		writeAndFlush(w, data)
	}

	if chunk.IsFinal() {
		// The final frame of a stream carries the egress's refreshed load (mid-stream update): surface it to the peer table
		// right away.
		s.observeChunkLoad(peerID, chunk)

		return false
	}

	return true
}

func finishRequest(r *http.Request, start time.Time, status int) {
	metrics.RequestsTotal.WithLabelValues(metrics.LabelIngress, r.Method, metrics.StatusLabel(status)).Inc()
	observeDuration(start)
}

func observeDuration(start time.Time) {
	metrics.RequestDuration.WithLabelValues(metrics.LabelIngress).Observe(time.Since(start).Seconds())
}

func flushClient(w http.ResponseWriter) {
	if flusher, ok := w.(http.Flusher); ok {
		flusher.Flush()
	}
}

// flushWriter adapts an http.ResponseWriter to io.Writer, flushing after every Write so NDJSON streams arrive live.
type flushWriter struct{ w http.ResponseWriter }

func (fw *flushWriter) Write(p []byte) (int, error) {
	n, err := fw.w.Write(p)
	if n > 0 {
		flushClient(fw.w)
	}

	return n, err
}

// writeAndFlush writes data to the client and flushes so NDJSON streams arrive live.
func writeAndFlush(w http.ResponseWriter, data []byte) {
	_, _ = (&flushWriter{w}).Write(data)
}

// observeLoadFor forwards piggybacked egress load to the local peer table.
func (s *server) observeLoadFor(peerID string, resp *tunnel.HttpResponse) {
	if s.cfg.ObservePeerLoad == nil || peerID == "" {
		return
	}

	s.cfg.ObservePeerLoad(peerID, resp.LoadPercent(), resp.Inflight(), resp.Queue())
}

// observeChunkLoad forwards piggybacked egress load carried on the final StreamChunk frame of a response stream to the
// local peer table.
func (s *server) observeChunkLoad(peerID string, chunk *tunnel.StreamChunk) {
	if s.cfg.ObservePeerLoad == nil || peerID == "" {
		return
	}

	load := tunnelfb.StreamChunkLoadOf(chunk)

	s.cfg.ObservePeerLoad(peerID, load.Percent, load.Inflight, load.Queue)
}

// serveAggregatedTags answers /api/tags with the cluster-wide model list (self + synced peers), cached for the tags
// cache TTL.
func (s *server) serveAggregatedTags(w http.ResponseWriter) {
	body, ok := s.tags.Body()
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
