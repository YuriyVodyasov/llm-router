package membership

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/YuriyVodyasov/llm-router/internal/framing"
	"github.com/YuriyVodyasov/llm-router/internal/mtls"
	"github.com/YuriyVodyasov/llm-router/internal/quicx"
	"github.com/YuriyVodyasov/llm-router/internal/tunnelfb"
)

// startSyncServer runs a minimal QUIC accept loop dispatching control
// streams to the given Syncer, mirroring the egress transport behavior:
// read the first frame, decode NodeState, hand off to HandleIncoming.
func startSyncServer(t *testing.T, syncer *Syncer, paths *mtls.DevCertPaths) string {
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

			go handleTestConn(ctx, syncer, conn)
		}
	}()

	return listener.Addr().String()
}

func handleTestConn(ctx context.Context, syncer *Syncer, conn *quic.Conn) {
	defer func() { _ = conn.CloseWithError(0, "done") }()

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

func newTestSyncer(t *testing.T, selfID, hostname string, paths *mtls.DevCertPaths) (*Syncer, *Table) {
	t.Helper()

	clientTLS, err := mtls.LoadMTLSConfig("client", paths.ClientCert, paths.ClientKey, paths.CA, "egress")
	require.NoError(t, err)

	table := New(Config{SelfID: selfID})

	self := func() tunnelfb.NodeStateInfo {
		return tunnelfb.NodeStateInfo{
			ID:         selfID,
			Generation: 1,
			Hostname:   hostname,
			Version:    "test",
		}
	}

	return NewSyncer(table, quicx.NewConnCache(clientTLS, false), self), table
}

func TestSyncWithExchangesStatesOverQUIC(t *testing.T) {
	paths, genErr := mtls.GenerateDevCerts(t.TempDir())
	require.NoError(t, genErr)

	serverTable := New(Config{SelfID: "server-node"})

	serverSelf := func() tunnelfb.NodeStateInfo {
		return tunnelfb.NodeStateInfo{
			ID:         "server-node",
			Generation: 4,
			Hostname:   "gpu-box",
			GPU:        "RTX 4090",
			Models:     []tunnelfb.ModelEntry{{Name: "llama3.2", Size: 2_000_000_000}},
			Settings:   []tunnelfb.SettingEntry{{Key: "user_occupied", Value: "false", Version: 2, Writer: "server-node"}},
		}
	}

	serverSyncer := NewSyncer(serverTable, quicx.NewConnCache(nil, false), serverSelf)

	addr := startSyncServer(t, serverSyncer, paths)

	clientSyncer, clientTable := newTestSyncer(t, "client-node", "laptop", paths)

	var (
		mu             sync.Mutex
		serverObserved []tunnelfb.NodeStateInfo
		clientObserved []tunnelfb.NodeStateInfo
	)

	serverSyncer.OnPeerState = func(_ context.Context, id, _ string, state tunnelfb.NodeStateInfo) {
		assert.Equal(t, "client-node", id)
		mu.Lock()
		serverObserved = append(serverObserved, state)
		mu.Unlock()
	}

	clientSyncer.OnPeerState = func(_ context.Context, id, _ string, state tunnelfb.NodeStateInfo) {
		assert.Equal(t, "server-node", id)
		mu.Lock()
		clientObserved = append(clientObserved, state)
		mu.Unlock()
	}

	require.NoError(t, clientSyncer.SyncWith(t.Context(), addr))

	// Client learned the server from the reply frame.
	alive := clientTable.Alive(time.Now())
	require.Len(t, alive, 1)
	assert.Equal(t, "server-node", alive[0].ID)
	assert.Equal(t, uint64(4), alive[0].Gen)
	require.NotNil(t, alive[0].State)
	assert.Equal(t, "gpu-box", alive[0].State.Hostname)
	assert.Equal(t, "RTX 4090", alive[0].State.GPU)
	require.Len(t, alive[0].State.Settings, 1)
	assert.Equal(t, "user_occupied", alive[0].State.Settings[0].Key)

	// Server learned the client: its apply runs before the reply write,
	// so by the time SyncWith returns the state must be there already.
	peers := serverTable.Alive(time.Now())
	require.Len(t, peers, 1)
	assert.Equal(t, "client-node", peers[0].ID)
	require.NotNil(t, peers[0].State)
	assert.Equal(t, "laptop", peers[0].State.Hostname)

	// The observer hook fired on both sides with the full decoded state.
	mu.Lock()
	clientObs := make([]tunnelfb.NodeStateInfo, len(clientObserved))
	copy(clientObs, clientObserved)
	serverObs := make([]tunnelfb.NodeStateInfo, len(serverObserved))
	copy(serverObs, serverObserved)
	mu.Unlock()

	require.Len(t, clientObs, 1)
	assert.Equal(t, "gpu-box", clientObs[0].Hostname)
	require.Len(t, clientObs[0].Settings, 1, "settings must ride through the exchange")
	assert.Equal(t, uint64(2), clientObs[0].Settings[0].Version)

	require.Len(t, serverObs, 1)
	assert.Equal(t, "laptop", serverObs[0].Hostname)
}

func TestSyncWithUnreachablePeerFailsFast(t *testing.T) {
	paths, genErr := mtls.GenerateDevCerts(t.TempDir())
	require.NoError(t, genErr)

	syncer, _ := newTestSyncer(t, "lonely", "nowhere", paths)

	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()

	err := syncer.SyncWith(ctx, "127.0.0.1:1")
	require.Error(t, err)
	assert.Empty(t, syncer.table.Alive(time.Now()))
}

// TestSyncWithDetectsSelfCollision: an exchange partner answering with OUR
// node id from a foreign hostname is a cloned node — the hook must fire.
func TestSyncWithDetectsSelfCollision(t *testing.T) {
	paths, genErr := mtls.GenerateDevCerts(t.TempDir())
	require.NoError(t, genErr)

	// The "peer" claims our identity under someone else's hostname.
	twinTable := New(Config{SelfID: "twin"})
	twinSyncer := NewSyncer(twinTable, quicx.NewConnCache(nil, false), func() tunnelfb.NodeStateInfo {
		return tunnelfb.NodeStateInfo{ID: "client-node", Hostname: "twin-box", Generation: 9}
	})

	addr := startSyncServer(t, twinSyncer, paths)

	clientTLS, err := mtls.LoadMTLSConfig("client", paths.ClientCert, paths.ClientKey, paths.CA, "egress")
	require.NoError(t, err)

	table := New(Config{SelfID: "client-node"})
	syncer := NewSyncer(table, quicx.NewConnCache(clientTLS, false), func() tunnelfb.NodeStateInfo {
		return tunnelfb.NodeStateInfo{ID: "client-node", Hostname: "real-host"}
	})

	var detail string

	syncer.OnSelfCollision = func(_ context.Context, d string) { detail = d }

	ctx := t.Context()

	require.NoError(t, syncer.SyncWith(ctx, addr))
	assert.Contains(t, detail, "twin-box", "twin hostname reported")
}

// TestHandleIncomingSuppressesSelfEcho: same id AND same hostname over
// loopback is our own traffic (self-dial), not a collision.
func TestHandleIncomingSuppressesSelfEcho(t *testing.T) {
	paths, genErr := mtls.GenerateDevCerts(t.TempDir())
	require.NoError(t, genErr)

	echoTable := New(Config{SelfID: "echo"})
	echoSyncer := NewSyncer(echoTable, quicx.NewConnCache(nil, false), func() tunnelfb.NodeStateInfo {
		return tunnelfb.NodeStateInfo{ID: "client-node", Hostname: "real-host", Generation: 3}
	})

	addr := startSyncServer(t, echoSyncer, paths)

	clientTLS, err := mtls.LoadMTLSConfig("client", paths.ClientCert, paths.ClientKey, paths.CA, "egress")
	require.NoError(t, err)

	table := New(Config{SelfID: "client-node"})
	syncer := NewSyncer(table, quicx.NewConnCache(clientTLS, false), func() tunnelfb.NodeStateInfo {
		return tunnelfb.NodeStateInfo{ID: "client-node", Hostname: "real-host"}
	})

	fired := false

	syncer.OnSelfCollision = func(_ context.Context, _ string) { fired = true }

	ctx := t.Context()

	require.NoError(t, syncer.SyncWith(ctx, addr))
	assert.False(t, fired, "loopback echo with matching hostname is not a twin")
}

// startStallSyncServer runs a QUIC control responder that reads the client's
// NodeState but never writes its reply, so the client's reply read blocks.
// received is closed once the client's frame has been consumed, i.e. the
// client is surely parked in its reply read when the caller cancels.
func startStallSyncServer(t *testing.T, paths *mtls.DevCertPaths, received chan struct{}) string {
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

			go func(c *quic.Conn) {
				defer func() { _ = c.CloseWithError(0, "done") }()

				stream, streamErr := c.AcceptStream(ctx)
				if streamErr != nil {
					return
				}

				// Consume the client's frame, then never answer.
				_, frameErr := framing.ReadFrame(stream)
				if frameErr != nil {
					return
				}

				close(received)
			}(conn)
		}
	}()

	return listener.Addr().String()
}

// TestSyncWithUnblocksOnContextCancel proves the reply read is bounded by ctx:
// against a peer that accepts but never answers, a canceled ctx must unblock
// SyncWith instead of waiting for the QUIC idle timeout. This is the seam-1
// regression for the shutdown hang.
func TestSyncWithUnblocksOnContextCancel(t *testing.T) {
	paths, genErr := mtls.GenerateDevCerts(t.TempDir())
	require.NoError(t, genErr)

	received := make(chan struct{})
	addr := startStallSyncServer(t, paths, received)

	syncer, _ := newTestSyncer(t, "lonely", "nowhere", paths)

	ctx, cancel := context.WithCancel(t.Context())

	done := make(chan error, 1)

	go func() { done <- syncer.SyncWith(ctx, addr) }()

	// Wait until the client is surely parked in its reply read, then cut it.
	select {
	case <-received:
	case <-time.After(3 * time.Second):
		t.Fatal("peer never consumed the client frame")
	}

	cancel()

	select {
	case err := <-done:
		require.Error(t, err, "a stalled read must not succeed")
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(2 * time.Second):
		t.Fatal("SyncWith did not unblock on context cancel")
	}

	assert.Empty(t, syncer.table.Alive(time.Now()), "a failed sync must not record the peer")
}

// TestSyncWithDoesNotDropSharedConnOnControlError proves a control-plane
// failure (here: reply read canceled by timeout) must not drop the shared
// QUIC connection, because data-plane streams may be multiplexed on it (P0-B).
// It also proves the same connection remains usable for another stream after
// the control timeout — the data-plane survival property.
func TestSyncWithDoesNotDropSharedConnOnControlError(t *testing.T) {
	paths, genErr := mtls.GenerateDevCerts(t.TempDir())
	require.NoError(t, genErr)

	serverTLS, err := mtls.LoadMTLSConfig("server", paths.ServerCert, paths.ServerKey, paths.CA, "")
	require.NoError(t, err)

	listener, err := quicx.ListenQUIC("127.0.0.1:0", serverTLS, quicx.QuicConfig(false, false))
	require.NoError(t, err)

	t.Cleanup(func() { _ = listener.Close() })

	received := make(chan struct{})
	release := make(chan struct{})
	echoDone := make(chan struct{})

	go func() {
		conn, acceptErr := listener.Accept(t.Context())
		if acceptErr != nil {
			return
		}
		defer func() { _ = conn.CloseWithError(0, "done") }()

		// First stream: control sync — consume frame, never answer, keep conn alive.
		stream, streamErr := conn.AcceptStream(t.Context())
		if streamErr != nil {
			return
		}
		_, frameErr := framing.ReadFrame(stream)
		if frameErr != nil {
			return
		}
		close(received)
		<-release

		// Second stream: proves the conn survived the control timeout (data-plane use).
		stream2, err2 := conn.AcceptStream(t.Context())
		if err2 != nil {
			return
		}
		frame2, err2 := framing.ReadFrame(stream2)
		if err2 != nil {
			return
		}
		_ = framing.WriteFrame(stream2, frame2)
		close(echoDone)
	}()

	clientTLS, err := mtls.LoadMTLSConfig("client", paths.ClientCert, paths.ClientKey, paths.CA, "egress")
	require.NoError(t, err)

	cache := quicx.NewConnCache(clientTLS, false)

	var drops atomic.Int32
	cache.OnDrop = func() { drops.Add(1) }

	table := New(Config{SelfID: "lonely"})
	syncer := NewSyncer(table, cache, func() tunnelfb.NodeStateInfo {
		return tunnelfb.NodeStateInfo{ID: "lonely", Hostname: "nowhere", Version: "test", Generation: 1}
	})

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- syncer.SyncWith(ctx, listener.Addr().String()) }()

	select {
	case <-received:
	case <-time.After(3 * time.Second):
		t.Fatal("peer never consumed the client frame")
	}

	cancel()

	select {
	case syncErr := <-done:
		require.Error(t, syncErr)
	case <-time.After(2 * time.Second):
		t.Fatal("SyncWith did not unblock on context cancel")
	}

	close(release)

	assert.EqualValues(t, 0, drops.Load(), "control-plane error must not drop shared conn (P0-B)")
	assert.Equal(t, 1, cache.Len(), "shared conn must remain cached for data-plane reuse")

	// The critical property: another stream on the same cached connection still works.
	conn, err := cache.Get(t.Context(), listener.Addr().String())
	require.NoError(t, err)

	stream, err := conn.OpenStreamSync(t.Context())
	require.NoError(t, err)
	defer func() { _ = stream.Close() }()

	msg := []byte("ping-after-control-timeout")
	require.NoError(t, framing.WriteFrame(stream, msg))

	select {
	case <-echoDone:
	case <-time.After(3 * time.Second):
		t.Fatal("data-plane stream did not complete on shared conn after control timeout")
	}
}

// TestSyncWithBuildsStateOncePerExchange pins the P2-T fix: one exchange
// builds the announcement snapshot exactly once (the reply frame and the
// twin-detection check share it), not once per consumer. The twin path is
// the case that used to build twice.
func TestSyncWithBuildsStateOncePerExchange(t *testing.T) {
	paths, genErr := mtls.GenerateDevCerts(t.TempDir())
	require.NoError(t, genErr)

	// The "peer" claims our identity under someone else's hostname (a twin),
	// so the collision path fires — the case that used to build state twice.
	twinTable := New(Config{SelfID: "twin"})
	twinSyncer := NewSyncer(twinTable, quicx.NewConnCache(nil, false), func() tunnelfb.NodeStateInfo {
		return tunnelfb.NodeStateInfo{ID: "client-node", Hostname: "twin-box", Generation: 9}
	})

	addr := startSyncServer(t, twinSyncer, paths)

	clientTLS, err := mtls.LoadMTLSConfig("client", paths.ClientCert, paths.ClientKey, paths.CA, "egress")
	require.NoError(t, err)

	var builds atomic.Int32

	table := New(Config{SelfID: "client-node"})
	syncer := NewSyncer(table, quicx.NewConnCache(clientTLS, false), func() tunnelfb.NodeStateInfo {
		builds.Add(1)

		return tunnelfb.NodeStateInfo{ID: "client-node", Hostname: "real-host"}
	})

	syncer.OnSelfCollision = func(_ context.Context, _ string) {}

	require.NoError(t, syncer.SyncWith(t.Context(), addr))
	assert.Equal(t, int32(1), builds.Load(), "state must be built exactly once per exchange")
}

// TestHandleIncomingBuildsStateOncePerExchange pins the same fix on the
// inbound path: the reply frame and the twin-detection check share one
// snapshot. The client claims the server's identity, so the server's
// collision path fires — the case that used to build state twice.
func TestHandleIncomingBuildsStateOncePerExchange(t *testing.T) {
	paths, genErr := mtls.GenerateDevCerts(t.TempDir())
	require.NoError(t, genErr)

	var builds atomic.Int32

	serverTable := New(Config{SelfID: "server-node"})
	serverSyncer := NewSyncer(serverTable, quicx.NewConnCache(nil, false), func() tunnelfb.NodeStateInfo {
		builds.Add(1)

		return tunnelfb.NodeStateInfo{ID: "server-node", Hostname: "gpu-box"}
	})
	serverSyncer.OnSelfCollision = func(_ context.Context, _ string) {}

	addr := startSyncServer(t, serverSyncer, paths)

	clientTLS, err := mtls.LoadMTLSConfig("client", paths.ClientCert, paths.ClientKey, paths.CA, "egress")
	require.NoError(t, err)

	// The client claims the server's id under a different hostname: a twin
	// of the server, so the server's collision path fires.
	clientTable := New(Config{SelfID: "server-node"})
	clientSyncer := NewSyncer(clientTable, quicx.NewConnCache(clientTLS, false), func() tunnelfb.NodeStateInfo {
		return tunnelfb.NodeStateInfo{ID: "server-node", Hostname: "twin-box"}
	})

	require.NoError(t, clientSyncer.SyncWith(t.Context(), addr))

	require.Eventually(t, func() bool { return builds.Load() == 1 },
		2*time.Second, 5*time.Millisecond, "server must build state exactly once per inbound exchange")
}
