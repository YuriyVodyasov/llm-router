package cluster

import (
	"context"
	"net"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/YuriyVodyasov/llm-router/internal/discovery"
	"github.com/YuriyVodyasov/llm-router/internal/framing"
	"github.com/YuriyVodyasov/llm-router/internal/membership"
	"github.com/YuriyVodyasov/llm-router/internal/mtls"
	"github.com/YuriyVodyasov/llm-router/internal/quicx"
	"github.com/YuriyVodyasov/llm-router/internal/store"
	"github.com/YuriyVodyasov/llm-router/internal/tunnelfb"
)

// testPlane wires a control-plane instance over a table, an optional syncer
// and store; loops and client mTLS are left out so the concern under test
// stays isolated.
func testPlane(table *membership.Table, syncer *membership.Syncer, st *store.Store) *plane {
	return newPlane(planeConfig{
		table:         table,
		syncer:        syncer,
		db:            st,
		selfID:        func() string { return "self-test" },
		gen:           func() uint64 { return 1 },
		bump:          func() {},
		ollamaURL:     "",
		quicPort:      0,
		broadcastPort: 0,
	})
}

// startSyncEcho runs a minimal control-stream responder for the given
// syncer, mirroring the egress transport demultiplexing.
func startSyncEcho(t *testing.T, syncer *membership.Syncer, paths *mtls.DevCertPaths) string {
	t.Helper()

	serverTLS, err := mtls.LoadMTLSConfig("server", paths.ServerCert, paths.ServerKey, paths.CA, "")
	require.NoError(t, err)

	listener, err := quicx.ListenQUIC("127.0.0.1:0", serverTLS, quicx.QuicConfig(false, false))
	require.NoError(t, err)

	t.Cleanup(func() { _ = listener.Close() })

	ctx := t.Context()

	go func() {
		for {
			conn, acceptErr := listener.Accept(ctx)
			if acceptErr != nil {
				return
			}

			go serveSyncConn(ctx, syncer, conn)
		}
	}()

	return listener.Addr().String()
}

func serveSyncConn(ctx context.Context, syncer *membership.Syncer, conn *quic.Conn) {
	for {
		stream, streamErr := conn.AcceptStream(ctx)
		if streamErr != nil {
			return
		}

		frame, readErr := framing.ReadFrame(stream)
		if readErr != nil {
			return
		}

		state, ok := tunnelfb.ParseNodeState(frame)
		if !ok {
			return
		}

		info := tunnelfb.NodeStateInfoOf(state)
		syncer.HandleIncoming(ctx, stream, info.ID, conn.RemoteAddr().String(), &info)
	}
}

// TestDiscoveryKicksSyncForUnsyncedPeer proves the immediate-sync path: a
// discovery announcement of a brand-new (or still State==nil) peer enqueues a
// kick so syncLoop dials it right away instead of waiting for the next
// syncInterval tick, while repeated announcements of an already-synced peer do
// not. The decide-whether-to-kick gate lives in the discovery closure; kick()
// itself is fire-and-forget.
func TestDiscoveryKicksSyncForUnsyncedPeer(t *testing.T) {
	table := membership.New(membership.Config{SelfID: "self-test"})

	p := testPlane(table, nil, nil)

	// Model the discovery handler exactly as discoveryLoop wires it.
	onAnnouncement := func(id string) {
		if p.cfg.table.ObserveAnnouncement(discovery.Announcement{NodeID: id, Port: 4433}, time.Now()) {
			p.kick()
		}
	}

	// Brand-new peer -> flagged -> a kick is enqueued.
	onAnnouncement("fresh-peer")
	select {
	case <-p.kickSync:
	default:
		t.Fatal("kick for a new peer was not enqueued")
	}

	// Still unsynced (State==nil) -> a second announcement kicks again.
	onAnnouncement("fresh-peer")
	select {
	case <-p.kickSync:
	default:
		t.Fatal("kick for an unsynced peer was not enqueued")
	}

	// After a state sync lands, the peer no longer triggers a kick.
	require.True(t, table.ApplyNodeState("fresh-peer", "10.0.0.9:4433",
		tunnelfb.NodeStateInfo{ID: "fresh-peer", Hostname: "h"}, 2, time.Now()))

	onAnnouncement("fresh-peer")
	select {
	case <-p.kickSync:
		t.Fatal("synced peer must not enqueue a kick")
	default:
	}
}

func TestSyncOnceSurvivesBlackHoledPeer(t *testing.T) {
	paths, err := mtls.GenerateDevCerts(t.TempDir())
	require.NoError(t, err)

	liveTable := membership.New(membership.Config{SelfID: "live-peer"})

	liveSyncer := membership.NewSyncer(liveTable, quicx.NewConnCache(nil, false), func() tunnelfb.NodeStateInfo {
		return tunnelfb.NodeStateInfo{ID: "live-peer", Generation: 7, Hostname: "live-box"}
	})

	liveAddr := startSyncEcho(t, liveSyncer, paths)

	sink, err := net.ListenPacket("udp", "127.0.0.1:0") // never read: handshake drops into the void
	require.NoError(t, err)

	t.Cleanup(func() { _ = sink.Close() })

	db, err := store.Open(context.Background(), filepath.Join(t.TempDir(), "node.db"))
	require.NoError(t, err)

	t.Cleanup(func() { _ = db.Close(context.Background()) })

	clientTLS, err := mtls.LoadMTLSConfig("client", paths.ClientCert, paths.ClientKey, paths.CA, "egress")
	require.NoError(t, err)

	table := membership.New(membership.Config{SelfID: "self-test"})
	syncer := membership.NewSyncer(table, quicx.NewConnCache(clientTLS, false), func() tunnelfb.NodeStateInfo {
		return tunnelfb.NodeStateInfo{ID: "self-test", Generation: 1}
	})

	var (
		mu     sync.Mutex
		merged = map[string]bool{}
	)

	syncer.OnPeerState = func(peerID, _ string, _ tunnelfb.NodeStateInfo) {
		mu.Lock()
		defer mu.Unlock()

		merged[peerID] = true
	}

	p := testPlane(table, syncer, db)

	now := time.Now()

	stub := tunnelfb.NodeStateInfo{ID: "stub"}

	require.True(t, table.ApplyNodeState("black-hole", sink.LocalAddr().String(), stub, 1, now))
	require.True(t, table.ApplyNodeState("live-peer", liveAddr, stub, 1, now))

	start := time.Now()
	p.syncOnce(context.Background())
	elapsed := time.Since(start)

	mu.Lock()
	defer mu.Unlock()

	assert.True(t, merged["live-peer"], "live peer of the same tick must still synchronize")
	assert.False(t, merged["black-hole"], "the sink cannot answer")
	assert.Less(t, elapsed, 10*time.Second, "one dead peer must not stall the tick")

	// A successful exchange doubles as an RTT probe: the live peer must
	// carry a positive smoothed measurement, the dead one stays unknown.
	for _, peer := range table.Alive(time.Now()) {
		switch peer.ID {
		case "live-peer":
			assert.Positive(t, peer.RTTMs, "successful sync records RTT")
		case "black-hole":
			assert.Zero(t, peer.RTTMs, "failed dials say nothing about latency")
		}
	}
}
