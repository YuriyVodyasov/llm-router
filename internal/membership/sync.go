package membership

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/quic-go/quic-go"

	"github.com/YuriyVodyasov/llm-router/internal/framing"
	"github.com/YuriyVodyasov/llm-router/internal/hostid"
	"github.com/YuriyVodyasov/llm-router/internal/quicx"
	"github.com/YuriyVodyasov/llm-router/internal/tunnelfb"
)

// StateSource returns this node's current state snapshot; the Generation
// field of the returned info must be filled by the source.
type StateSource func() tunnelfb.NodeStateInfo

// ErrNoPeerState is returned when a sync reply carries no NodeState payload.
var ErrNoPeerState = errors.New("peer sent no NodeState payload")

// Syncer exchanges full node states over QUIC control streams.
//
// Protocol (symmetric, one stream per exchange): both sides send their
// NodeState frame first; receiving the peer's frame completes the exchange.
// The first frame on a QUIC stream determines its kind — NodeState means
// control sync, HttpRequest means data plane (handled in egress/).
//
// Connections come from a shared quicx.ConnCache (the ingress data plane uses
// it too): control and content streams to a peer ride a single QUIC
// connection, and either side may Drop it to force a clean redial.
type Syncer struct {
	table *Table
	conns *quicx.ConnCache
	self  StateSource

	// OnPeerState observes every peer state merged into the table, whatever
	// the exchange direction (used e.g. to fold replicated settings into the
	// local DB). Optional; assign it before the first exchange.
	OnPeerState func(peerID, addr string, state tunnelfb.NodeStateInfo)

	// OnSelfCollision fires when an exchange partner claims OUR node id
	// while not being us — the signature of a cloned node. Optional.
	OnSelfCollision func(detail string)
}

// NewSyncer wires the state-exchange protocol to a peer table and a shared
// per-peer connection cache.
func NewSyncer(table *Table, conns *quicx.ConnCache, self StateSource) *Syncer {
	return &Syncer{ //nolint:exhaustruct_v5 // optional fields are assigned by the caller
		table: table,
		conns: conns,
		self:  self,
	}
}

// HandleIncoming processes the control part of an inbound stream after the
// transport demultiplexed the first frame. It records the sender's state and
// answers with our own, so one dial synchronizes both directions.
func (s *Syncer) HandleIncoming(
	_ context.Context,
	stream *quic.Stream,
	senderID, addr string,
	state *tunnelfb.NodeStateInfo,
) {
	if senderID != "" && state != nil {
		s.checkSelfCollision(senderID, addr, state.Hostname)

		s.table.ApplyNodeState(senderID, addr, *state, state.Generation, time.Now())

		if s.OnPeerState != nil {
			s.OnPeerState(senderID, addr, *state)
		}
	}

	own := s.self()

	err := framing.WriteFrame(stream, tunnelfb.BuildNodeState(own))
	if err != nil {
		slog.Warn("membership: reply to peer failed", "peer", addr, "error", err)
	}
}

// SyncWith dials (or reuses the shared cached connection to) a discovered
// peer and runs the exchange. Returns the peer's generation as recorded locally.
func (s *Syncer) SyncWith(ctx context.Context, peerAddr string) error {
	conn, err := s.conns.Get(ctx, peerAddr)
	if err != nil {
		return fmt.Errorf("dial peer %s: %w", peerAddr, err)
	}

	stream, err := conn.OpenStreamSync(ctx)
	if err != nil {
		s.conns.Drop(peerAddr)

		return fmt.Errorf("open control stream to %s: %w", peerAddr, err)
	}

	defer func() { _ = stream.Close() }()

	own := s.self()

	writeErr := framing.WriteFrame(stream, tunnelfb.BuildNodeState(own))
	if writeErr != nil {
		s.conns.Drop(peerAddr)

		return fmt.Errorf("send own state to %s: %w", peerAddr, writeErr)
	}

	frame, err := readPeerFrame(ctx, stream)
	if err != nil {
		s.conns.Drop(peerAddr)

		return fmt.Errorf("read peer state from %s: %w", peerAddr, err)
	}

	state, ok := tunnelfb.ParseNodeState(frame)
	if !ok || len(state.Id()) == 0 {
		s.conns.Drop(peerAddr)

		return ErrNoPeerState
	}

	peerID := string(state.Id())

	s.checkSelfCollision(peerID, peerAddr, string(state.Hostname()))
	info := tunnelfb.NodeStateInfoOf(state)

	s.table.ApplyNodeState(peerID, peerAddr, info, state.Generation(), time.Now())

	if s.OnPeerState != nil {
		s.OnPeerState(peerID, peerAddr, info)
	}

	return nil
}

// readPeerFrame awaits a single control reply, bounded by ctx: when ctx is
// canceled (a fast shutdown or the per-peer budget), the QUIC read is aborted
// via CancelRead instead of blocking until the stream's QUIC idle timeout.
// framing.ReadFrame itself is context-agnostic, so this is where the deadline
// is enforced.
func readPeerFrame(ctx context.Context, stream *quic.Stream) ([]byte, error) {
	type result struct {
		frame []byte
		err   error
	}

	done := make(chan result, 1)

	go func() {
		frame, err := framing.ReadFrame(stream)

		done <- result{frame: frame, err: err}
	}()

	select {
	case <-ctx.Done():
		// CancelRead unblocks the pending read; the goroutine returns on the
		// buffered channel, so it never blocks after we bail.
		stream.CancelRead(0)

		return nil, fmt.Errorf("sync read canceled: %w", ctx.Err())
	case res := <-done:
		return res.frame, res.err
	}
}

// CloseAll tears down the shared cached peer connections; used on shutdown.
// The ingress data plane closes the same cache, and CloseAll is idempotent.
func (s *Syncer) CloseAll() {
	s.conns.CloseAll()
}

// checkSelfCollision recognizes a cloned node: an exchange partner claiming
// our own id is a twin unless it is merely ourselves (self-dial or echoed
// packet — same hostname arriving from a local address). Detection fires the
// OnSelfCollision hook; the table keeps ignoring self-id entries either way.
func (s *Syncer) checkSelfCollision(senderID, senderAddr, seenHostname string) {
	if s.OnSelfCollision == nil || senderID == "" {
		return
	}

	own := s.self()
	if senderID != own.ID {
		return
	}

	if seenHostname == own.Hostname && hostid.IsLocalIP(senderAddr) {
		return // our own echo / self-dial, not a twin
	}

	s.OnSelfCollision(fmt.Sprintf(
		"our node id answered by %s (their hostname %q, ours %q)",
		senderAddr, seenHostname, own.Hostname))
}
