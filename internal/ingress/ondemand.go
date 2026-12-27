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
	"strings"
	"time"

	"github.com/quic-go/quic-go"

	"github.com/YuriyVodyasov/llm-router/internal/framing"
	"github.com/YuriyVodyasov/llm-router/internal/gen/tunnel"
	"github.com/YuriyVodyasov/llm-router/internal/metrics"
	"github.com/YuriyVodyasov/llm-router/internal/router"
	"github.com/YuriyVodyasov/llm-router/internal/tunnelfb"
)

const (
	// pullTargetLocal is the single-flight key target for this node's Ollama; peer targets use their dial address.
	pullTargetLocal = "local"

	// pullPath is the Ollama registry pull endpoint, hit by both the local Ollama and a peer through the tunnel.
	pullPath = "/api/pull"

	// onDemandPullTimeout bounds one lazy model pull; registry downloads of large models may legitimately run long.
	onDemandPullTimeout = 30 * time.Minute
)

// pullFlight is one in-flight lazy pull shared by every request missing the same model at the same target;
// err is written before done closes.
type pullFlight struct {
	done chan struct{}
	err  error
}

// ensureModel pulls model at target ("local" or a peer address) unless such
// a pull is already running, in which case it waits for the shared outcome.
func (s *server) ensureModel(ctx context.Context, target, model string) error {
	key := target + "\x00" + model

	flight, waiting := s.acquirePull(key)
	if waiting {
		select {
		case <-flight.done:
		case <-ctx.Done():
			return fmt.Errorf("wait for pull of %q: %w", model, ctx.Err())
		}

		return flight.err
	}

	var pullErr error

	if target == pullTargetLocal {
		pullErr = s.pullLocal(ctx, model)
	} else {
		pullErr = s.pullPeer(ctx, target, model)
	}

	if pullErr != nil {
		metrics.ModelAutoPull.WithLabelValues(metrics.ResultFail).Inc()
	} else {
		metrics.ModelAutoPull.WithLabelValues(metrics.ResultOK).Inc()
	}

	s.publishPullOutcome(key, flight, pullErr)

	return pullErr
}

// acquirePull returns the flight to wait on, or a fresh one this caller owns
// (waiting=false) and must publish. A finished flight is never handed back:
// a lookup that finds one replaces it with a live flight instead of returning
// a stale error.
func (s *server) acquirePull(key string) (*pullFlight, bool) {
	s.pullMu.Lock()
	defer s.pullMu.Unlock()

	if existing, ok := s.pullFlights[key]; ok {
		select {
		case <-existing.done:
			// Finished but not removed yet: fall through and take its place.

		default:
			return existing, true
		}
	}

	flight := &pullFlight{done: make(chan struct{})} //nolint:exhaustruct_v5 // err is set before done closes
	s.pullFlights[key] = flight

	return flight, false
}

// publishPullOutcome records the result, removes the flight and only then
// releases the waiters — all under one hold of pullMu. Removal must precede
// the close: the reverse order lets a lookup replace the flight before the
// delete, and the delete would then evict the replacement (two pulls for one model).
func (s *server) publishPullOutcome(key string, flight *pullFlight, pullErr error) {
	s.pullMu.Lock()
	defer s.pullMu.Unlock()

	flight.err = pullErr

	delete(s.pullFlights, key)
	close(flight.done)
}

// Pull failure sentinels; call sites wrap them with model/target context.
var (
	errUnexpectedPullStatus = errors.New("unexpected pull status")
	errNoPullResponseHead   = errors.New("peer sent no response head")
	errPeerRejectedPull     = errors.New("peer rejected the pull")
	errPullAborted          = errors.New("pull stream aborted mid-way")
)

// pullBody serializes the registry pull request for both transports.
func pullBody(model string) []byte {
	body, marshalErr := json.Marshal(map[string]string{
		"name":  model,
		"model": model,
	})
	if marshalErr != nil { // cannot happen for a flat string map
		panic(fmt.Sprintf("marshal pull body: %v", marshalErr))
	}

	return body
}

// pullLocal drives this node's Ollama through /api/pull, draining the progress stream.
func (s *server) pullLocal(ctx context.Context, model string) error {
	target := strings.TrimSuffix(s.cfg.LocalOllamaURL, "/") + pullPath

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target, bytes.NewReader(pullBody(model)))
	if err != nil {
		return fmt.Errorf("build local pull request: %w", err)
	}

	req.Header.Set("Content-Type", "application/json")

	resp, doErr := s.client.Do(req)
	if doErr != nil {
		return fmt.Errorf("local pull %q: %w", model, doErr)
	}

	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%w: local pull of %q answered %d", errUnexpectedPullStatus, model, resp.StatusCode)
	}

	_, copyErr := io.Copy(io.Discard, resp.Body)
	if copyErr != nil {
		return fmt.Errorf("drain local pull %q: %w", model, copyErr)
	}

	slog.Info("ingress: auto-pulled model into the local Ollama", "model", model)

	return nil
}

// pullPeer drives a peer's Ollama through the same pull over the data plane.
func (s *server) pullPeer(ctx context.Context, peerAddr, model string) error {
	conn, dialErr := s.peers.Get(ctx, peerAddr)
	if dialErr != nil {
		return fmt.Errorf("dial peer for pull of %q: %w", model, dialErr)
	}

	stream, openErr := conn.OpenStreamSync(ctx)
	if openErr != nil {
		return fmt.Errorf("open stream for pull of %q: %w", model, openErr)
	}

	defer func() { _ = stream.Close() }()

	req, buildErr := http.NewRequestWithContext(ctx, http.MethodPost, "http://cluster-pull"+pullPath, http.NoBody)
	if buildErr != nil {
		return fmt.Errorf("build pull request for peer: %w", buildErr)
	}

	req.Header.Set("Content-Type", "application/json")

	reqID := s.nextReqID()

	frameErr := s.sendRequestFrame(stream, req, reqID, false)
	if frameErr != nil {
		return fmt.Errorf("send pull frame to peer: %w", frameErr)
	}

	// The pull body is small and fully buffered: forward it as one chunk carrying the final marker.
	body := pullBody(model)

	chunk := tunnelfb.ClientChunk(reqID, body, true)

	chunkErr := framing.WriteFrame(stream, chunk)
	if chunkErr != nil {
		return fmt.Errorf("send pull body to peer: %w", chunkErr)
	}

	head, ok := readResponseHead(stream)
	if !ok {
		return fmt.Errorf("%w of %q from peer", errNoPullResponseHead, model)
	}

	if head.Status() >= http.StatusBadRequest {
		return fmt.Errorf("%w of %q: status %d", errPeerRejectedPull, model, head.Status())
	}

	if !drainStreamChunks(stream) {
		return fmt.Errorf("%w: %q at peer", errPullAborted, model)
	}

	slog.Info("ingress: peer auto-pulled model", "peer", peerAddr, "model", model)

	return nil
}

// drainStreamChunks consumes StreamChunk frames until the final one; reports whether the stream reached a clean end.
func drainStreamChunks(stream *quic.Stream) bool {
	for {
		frame, readErr := framing.ReadFrame(stream)
		if readErr != nil {
			return errors.Is(readErr, io.EOF)
		}

		msg := tunnelfb.ParseMessage(frame)

		switch msg.PayloadType() {
		case tunnel.PayloadStreamChunk:
			chunk, ok := tunnelfb.StreamChunkPayloadOf(msg)
			if ok && chunk.IsFinal() {
				return true
			}

		case tunnel.PayloadHttpResponse:
			// trailing final response after the last chunk
			return true

		case tunnel.PayloadNONE, tunnel.PayloadHttpRequest, tunnel.PayloadNodeState:
			// control-plane noise on a data stream: ignore
		}
	}
}

// maxErrorBodyBytes is the single owner of the error-body cap: it bounds both
// the tunneled error body buffered for the auto-pull decision and the local
// path's LimitReader bound. Oversized "errors" are streamed through untouched.
const maxErrorBodyBytes = framing.MaxMessageSize

// readErrorBody collects StreamChunk payloads following a head frame into one
// buffer. complete reports whether the whole body was buffered; when false the
// buffer holds only the prefix before the size cap, and the remaining frames
// are still on the stream for the caller to relay verbatim. A transport
// failure yields (nil, false) with the stream unusable.
func readErrorBody(stream *quic.Stream) ([]byte, bool) {
	var buf bytes.Buffer

	for {
		frame, err := framing.ReadFrame(stream)
		if err != nil {
			return nil, false
		}

		msg := tunnelfb.ParseMessage(frame)

		switch msg.PayloadType() {
		case tunnel.PayloadStreamChunk:
			chunk, ok := tunnelfb.StreamChunkPayloadOf(msg)
			if ok {
				buf.Write(chunk.DataBytes())

				if buf.Len() > maxErrorBodyBytes {
					// Stop buffering; the rest of the body remains on the stream.
					return buf.Bytes(), false
				}

				if chunk.IsFinal() {
					return buf.Bytes(), true
				}
			}

		case tunnel.PayloadHttpResponse:
			return buf.Bytes(), true

		case tunnel.PayloadNONE, tunnel.PayloadHttpRequest, tunnel.PayloadNodeState:
			// control-plane noise on a data stream: ignore
		}
	}
}

// missingModelResponse reports whether an upstream reply is Ollama's "model not found" answer that a lazy pull can fix.
func missingModelResponse(status int, body []byte) bool {
	if status != http.StatusNotFound {
		return false
	}

	var payload struct {
		Error string `json:"error"`
	}

	unmarshalErr := json.Unmarshal(body, &payload)
	if unmarshalErr != nil {
		return false
	}

	lowered := strings.ToLower(payload.Error)

	return strings.Contains(lowered, "not found") && strings.Contains(lowered, "pull")
}

// autoPullCandidate returns the model name when this request is the kind a lazy pull can serve: a routable POST whose
// JSON names a model.
func autoPullCandidate(r *http.Request, body []byte) string {
	req := router.ParseRequest(r.Method, r.URL.Path, body)
	if !req.HasModel {
		return ""
	}

	return req.Model
}

// beginAutoPull runs the shared prologue of the auto-pull wrappers: extract
// the model, log the intent and drive the pull (via ensureModel, which
// single-flights) under the pull timeout. The pull ctx is detached from the
// request context on purpose: a client disconnect must not abort an in-flight
// model download. On failure it cancels and reports ok=false (cancel is nil).
func (s *server) beginAutoPull(
	ctx context.Context,
	r *http.Request,
	bodyPrefix []byte,
	target string,
	logLabel string,
) (context.Context, context.CancelFunc, bool) {
	model := autoPullCandidate(r, bodyPrefix)
	if model == "" {
		return nil, nil, false
	}

	slog.Info("ingress: auto-pulling missing model", "target", logLabel, "model", model)

	pullCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), onDemandPullTimeout)

	pullErr := s.ensureModel(pullCtx, target, model)
	if pullErr != nil {
		slog.Warn("ingress: auto-pull failed", "target", logLabel, "model", model, "error", pullErr)
		cancel()

		return nil, nil, false
	}

	return pullCtx, cancel, true
}

// pullAndRetryPeer runs the lazy pull for this request's model at the peer and
// replays the request once on a fresh stream; on failure the caller still owes
// the client the original 404, which streams out through the normal path.
func (s *server) pullAndRetryPeer(
	w http.ResponseWriter,
	r *http.Request,
	bodyPrefix []byte,
	peerAddr string,
	peerID string,
) bool {
	pullCtx, cancel, ok := s.beginAutoPull(r.Context(), r, bodyPrefix, peerAddr, peerID)
	if !ok {
		return false
	}

	defer cancel()

	conn, dialErr := s.peers.Get(pullCtx, peerAddr)
	if dialErr != nil {
		slog.Warn("ingress: reconnect after auto-pull", "peer", peerAddr, "error", dialErr)

		return false
	}

	// The replay re-uses the fully buffered body (the caller only reaches this path when bodyComplete is true).
	result := s.forwardOverStream(w, r, bodyPrefix, true, conn, peerAddr, peerID, false)

	return result.done
}

// pullAndRetryLocal runs the lazy pull for this request's model at the local
// Ollama and replays the request once; on failure the caller still owes the
// client the buffered error.
func (s *server) pullAndRetryLocal(w http.ResponseWriter, r *http.Request, bodyPrefix []byte, start time.Time) bool {
	_, cancel, ok := s.beginAutoPull(r.Context(), r, bodyPrefix, pullTargetLocal, pullTargetLocal)
	if !ok {
		return false
	}

	defer cancel()

	s.proxyLocalAttempt(w, r, bodyPrefix, true, start, false)

	return true
}
