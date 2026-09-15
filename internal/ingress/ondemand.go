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

	flatbuffers "github.com/google/flatbuffers/go"
	"github.com/quic-go/quic-go"

	"github.com/YuriyVodyasov/llm-router/internal/framing"
	"github.com/YuriyVodyasov/llm-router/internal/gen/tunnel"
	"github.com/YuriyVodyasov/llm-router/internal/metrics"
	"github.com/YuriyVodyasov/llm-router/internal/router"
	"github.com/YuriyVodyasov/llm-router/internal/tunnelfb"
)

// pullTargetLocal is the single-flight key target for this node's Ollama.
const pullTargetLocal = "local"

// pullFlight is one in-flight lazy pull shared by requests missing the same
// model at the same target; err is set before done closes.
type pullFlight struct {
	done chan struct{}
	err  error
}

// ensureModel pulls model at target, or waits for the shared in-flight pull.
func (s *server) ensureModel(ctx context.Context, target, model string) error {
	key := target + "\x00" + model

	s.pullMu.Lock()

	if s.pullFlights == nil {
		s.pullFlights = make(map[string]*pullFlight)
	}

	if flight, ok := s.pullFlights[key]; ok {
		s.pullMu.Unlock()

		select {
		case <-flight.done:
		case <-ctx.Done():
			return fmt.Errorf("wait for pull of %q: %w", model, ctx.Err())
		}

		return flight.err
	}

	flight := &pullFlight{done: make(chan struct{})} //nolint:exhaustruct_v5 // err is set before done closes
	s.pullFlights[key] = flight
	s.pullMu.Unlock()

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

	flight.err = pullErr
	close(flight.done)

	s.pullMu.Lock()
	delete(s.pullFlights, key)
	s.pullMu.Unlock()

	return pullErr
}

// Pull failure sentinels; call sites wrap them with model/target context.
var (
	errUnexpectedPullStatus = errors.New("unexpected pull status")
	errNoPullResponseHead   = errors.New("peer sent no response head")
	errPeerRejectedPull     = errors.New("peer rejected the pull")
	errPullAborted          = errors.New("pull stream aborted mid-way")
)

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

	// The pull body is small and fully buffered: forward it as one chunk
	// that also carries the final marker.
	body := pullBody(model)

	chunk := tunnelfb.BuildStreamChunk(reqID, body, true, chunkDirectionClientToServer,
		tunnelfb.LoadInfo{Percent: 0, Inflight: 0, Queue: 0})

	chunkErr := framing.WriteFrame(stream, chunk)
	if chunkErr != nil {
		return fmt.Errorf("send pull body to peer: %w", chunkErr)
	}

	head, ok := readResponseHead(stream)
	if !ok || head.msgType != tunnel.PayloadHttpResponse {
		return fmt.Errorf("%w of %q from peer", errNoPullResponseHead, model)
	}

	if head.resp.Status() >= http.StatusBadRequest {
		return fmt.Errorf("%w of %q: status %d", errPeerRejectedPull, model, head.resp.Status())
	}

	if !drainStreamChunks(stream) {
		return fmt.Errorf("%w: %q at peer", errPullAborted, model)
	}

	slog.Info("ingress: peer auto-pulled model", "peer", peerAddr, "model", model)

	return nil
}

// drainStreamChunks consumes StreamChunk frames until the final one; it
// reports whether the stream reached a clean end.
func drainStreamChunks(stream *quic.Stream) bool {
	for {
		frame, readErr := framing.ReadFrame(stream)
		if readErr != nil {
			return errors.Is(readErr, io.EOF)
		}

		msg := tunnelfb.ParseMessage(frame)

		switch msg.PayloadType() {
		case tunnel.PayloadStreamChunk:
			chunk := new(tunnel.StreamChunk)

			table := &flatbuffers.Table{}
			if msg.Payload(table) {
				chunk.Init(table.Bytes, table.Pos)

				if chunk.IsFinal() {
					return true
				}
			}

		case tunnel.PayloadHttpResponse:
			// trailing final response after the last chunk
			return true

		case tunnel.PayloadNONE, tunnel.PayloadHttpRequest, tunnel.PayloadNodeState:
			// control-plane noise on a data stream: ignore
		}
	}
}

// maxErrorBodyBytes caps how much of a tunneled error body is buffered for the
// auto-pull decision; larger bodies stream through untouched.
const maxErrorBodyBytes = framing.MaxMessageSize

// readErrorBody collects StreamChunk payloads following a head frame into
// one buffer. complete reports whether the whole body was buffered; when it
// is false the buffer holds only the prefix read before the size cap, and
// the remaining frames are still sitting on the stream for the caller to
// relay verbatim. A transport failure yields (nil, false) with the stream
// unusable.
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
			chunk := new(tunnel.StreamChunk)

			table := &flatbuffers.Table{}
			if msg.Payload(table) {
				chunk.Init(table.Bytes, table.Pos)

				buf.Write(chunk.DataBytes())

				if buf.Len() > maxErrorBodyBytes {
					// Stop buffering; whatever was read stays in the buffer
					// and the rest of the body remains on the stream.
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

// missingModelResponse reports whether an upstream reply is Ollama's
// "model not found" answer that a lazy pull can fix.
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

// autoPullCandidate returns the model name when this request is the kind a
// lazy pull can serve: a routable POST whose JSON names a model.
func autoPullCandidate(r *http.Request, body []byte) string {
	req := router.ParseRequest(r.Method, r.URL.Path, body)
	if !req.HasModel {
		return ""
	}

	return req.Model
}
