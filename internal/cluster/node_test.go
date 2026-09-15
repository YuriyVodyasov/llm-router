package cluster

import (
	"context"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/YuriyVodyasov/llm-router/internal/discovery"
	"github.com/YuriyVodyasov/llm-router/internal/membership"
	"github.com/YuriyVodyasov/llm-router/internal/mtls"
	"github.com/YuriyVodyasov/llm-router/internal/occupied"
	"github.com/YuriyVodyasov/llm-router/internal/router"
	"github.com/YuriyVodyasov/llm-router/internal/store"
	"github.com/YuriyVodyasov/llm-router/internal/tunnelfb"
)

func openTestStore(t *testing.T) *store.Store {
	t.Helper()

	st, err := store.Open(context.Background(), filepath.Join(t.TempDir(), "node.db"))
	require.NoError(t, err)

	t.Cleanup(func() { _ = st.Close(context.Background()) })

	return st
}

// testNode wires a minimal Node over a temp store and detector for unit
// tests; no ports are bound and no loops run.
func testNode(t *testing.T) *Node {
	t.Helper()

	st := openTestStore(t)
	table := membership.New(membership.Config{SelfID: "node-test"})
	detector := occupied.New(occupied.Config{})

	n := &Node{
		db:              st,
		table:           table,
		syncer:          nil,
		gen:             atomic.Uint64{},
		selfID:          atomic.Value{},
		hostname:        "node-test",
		nodeVer:         "test",
		userMachine:     false,
		ollamaURL:       "",
		quicPort:        0,
		broadcastPort:   0,
		occupied:        detector,
		shared:          atomic.Bool{},
		routingTable:    atomic.Pointer[router.RoutingTable]{},
		localIP:         nil,
		Manager:         nil,
		plane:           nil,
		rotation:        nil,
		telemetry:       nil,
		events:          newEventLog(st),
		settingsMu:      sync.Mutex{},
		settingsGen:     0,
		settingsValid:   false,
		settingsEntries: nil,
	}
	n.selfID.Store("node-test")
	n.gen.Store(1)

	n.plane = newPlane(planeConfig{
		table:         table,
		syncer:        nil,
		db:            st,
		selfID:        n.SelfID,
		gen:           n.gen.Load,
		bump:          func() { n.gen.Add(1) },
		ollamaURL:     "",
		quicPort:      0,
		broadcastPort: 0,
	})
	n.telemetry = newTelemetry(detector, func() { n.gen.Add(1) }, n.gen.Load, "")
	n.rotation = newRotation(rotationConfig{
		db:               st,
		hostname:         "node-test",
		fingerprint:      "test-fp",
		applyRotated:     n.applyRotatedID,
		restartDiscovery: n.plane.restartDiscovery,
	})

	return n
}

// TestStartWiresSyncerCallbacks is a regression guard: Start must finish
// constructing the syncer before wiring its callbacks. A callback wired
// before NewSyncer dereferences a nil syncer and panics at startup.
func TestStartWiresSyncerCallbacks(t *testing.T) {
	paths, err := mtls.GenerateDevCerts(t.TempDir())
	require.NoError(t, err)

	n, err := Start(context.Background(), Config{
		DBPath:     filepath.Join(t.TempDir(), "node.db"),
		QUICPort:   4433,
		OllamaURL:  "http://127.0.0.1:11434",
		ClientCert: paths.ClientCert,
		ClientKey:  paths.ClientKey,
		CA:         paths.CA,
	})
	require.NoError(t, err)

	t.Cleanup(func() { _ = n.Stop(context.Background()) })

	// The syncer exists and both callbacks are wired — wiring a callback before
	// the syncer is constructed used to panic on a nil dereference.
	require.NotNil(t, n.syncer, "Start must build the syncer")
	require.NotNil(t, n.syncer.OnSelfCollision, "twin-detection callback must be wired")
	require.NotNil(t, n.syncer.OnPeerState, "settings-merge callback must be wired")
}

// TestSelfAddrPairsLocalIPWithQuicPort guards the console self-row address:
// the advertised host:port is the supplied local IP joined to the announced
// QUIC port, and degrades to "" when no local IP is resolvable.
func TestSelfAddrPairsLocalIPWithQuicPort(t *testing.T) {
	n := testNode(t)

	n.localIP = func() string { return "10.0.0.9" }
	n.quicPort = 4433

	require.Equal(t, "10.0.0.9:4433", n.SelfAddr())

	n.localIP = func() string { return "" }
	require.Empty(t, n.SelfAddr(), "unresolvable local IP yields empty self address")
}

// TestCurrentStateCarriesShareFlag: the self-announcement reflects the share
// opt-out so peers filter this node out of candidate collection.
func TestCurrentStateCarriesShareFlag(t *testing.T) {
	n := testNode(t)

	n.shared.Store(true)
	require.True(t, n.CurrentState().Shared)

	n.shared.Store(false)
	require.False(t, n.CurrentState().Shared)
}

// TestCurrentStateCarriesUserMachineFlag: the self-announcement reflects the
// node's user-machine role instead of a hardcoded value (the field is a
// silent zero when not wired, so its owner must feed it real data).
func TestCurrentStateCarriesUserMachineFlag(t *testing.T) {
	n := testNode(t)

	require.False(t, n.CurrentState().IsUserMachine, "default node is not a user machine")

	n.userMachine = true
	require.True(t, n.CurrentState().IsUserMachine, "flag must reach the self-announcement")
}

// TestRouterFacingSeams: the ingress-router config binds to the runtime's
// public seams (AlivePeers/ObservePeerLoad/RecordEvent) instead of the raw
// table and store, so the composition root no longer reaches inside.
func TestRouterFacingSeams(t *testing.T) {
	ctx := context.Background()

	n := testNode(t)

	require.Empty(t, n.AlivePeers(), "fresh runtime has no peers")

	n.table.ObserveAnnouncement(discovery.Announcement{NodeID: "peer-1", Port: 4433}, time.Now())
	require.Len(t, n.AlivePeers(), 1, "AlivePeers reflects discovered peers")

	// ObserveLoad refreshes an existing state; seed one, then assert the
	// observation reaches the table through the seam.
	n.table.ApplyNodeState("peer-1", "10.0.0.9:4433", tunnelfb.NodeStateInfo{ID: "peer-1"}, 1, time.Now())
	n.ObservePeerLoad("peer-1", 50, 3, 1)
	require.EqualValues(t, 50, n.AlivePeers()[0].State.LoadPercent, "observe must reach the table")

	n.RecordEvent(store.RouteEvent{
		Time:   time.Now(),
		Action: "remote",
		Model:  "llama3.2:latest",
	})

	// RecordEvent is async: drain the writer so the queue's tail flushes to the
	// store before we read it back.
	n.events.drain()

	events, err := n.db.Events(ctx, 10)
	require.NoError(t, err)
	require.Len(t, events, 1, "RecordEvent must persist the routing decision")
	require.Equal(t, "llama3.2:latest", events[0].Model)
}

// fakeTunnelLoad is a LoadSource stub for announcement tests.
type fakeTunnelLoad struct {
	load tunnelfb.LoadInfo
	busy time.Time
}

func (f fakeTunnelLoad) CurrentLoad() tunnelfb.LoadInfo {
	return f.load
}

func (f fakeTunnelLoad) LastBusy() time.Time {
	return f.busy
}

// TestCurrentStateCarriesTunnelLoad: once the egress role attaches, self
// announcements carry its live inflight/queue; before that they stay zero.
func TestCurrentStateCarriesTunnelLoad(t *testing.T) {
	n := testNode(t)

	inflight, queue := n.telemetry.loadSnapshot()
	require.Zero(t, inflight)
	require.Zero(t, queue)
	require.Zero(t, n.CurrentState().Inflight)

	n.telemetry.attachLoad(fakeTunnelLoad{
		load: tunnelfb.LoadInfo{
			Percent:  50,
			Inflight: 4,
			Queue:    2,
		},
		busy: time.Now(),
	})

	inflight, queue = n.telemetry.loadSnapshot()
	require.EqualValues(t, 4, inflight)
	require.EqualValues(t, 2, queue)

	state := n.CurrentState()
	require.EqualValues(t, 4, state.Inflight)
	require.EqualValues(t, 2, state.Queue)
	// Machine-wide load stays owned by sysinfo, not by tunnel saturation.
	require.NotEqual(t, uint8(50), state.LoadPercent)
}

// TestOnSelfCollisionRotatesOncePerCooldown: runtime twin detection rotates
// the node id (persisted + table + announcements), throttled by cooldown.
func TestOnSelfCollisionRotatesOncePerCooldown(t *testing.T) {
	ctx := context.Background()
	n := testNode(t)

	original := n.SelfID()
	require.NotEmpty(t, original)

	n.rotation.onSelfCollision("first sighting")

	rotated := n.SelfID()
	require.NotEqual(t, original, rotated, "id must rotate on collision")

	// The rotation persisted: reopening the store yields the new identity.
	reopened, err := n.db.GetOrCreateIdentity(ctx, "node-test", "")
	require.NoError(t, err)
	require.Equal(t, rotated, reopened.ID)

	// The membership table adopted the rotated id: announcements carrying it
	// are filtered as self.
	peerCount := n.table.Len()

	n.table.ObserveAnnouncement(discovery.Announcement{NodeID: rotated, Port: 1}, time.Now())
	require.Equal(t, peerCount, n.table.Len(), "rotated id is the new self")

	// Cooldown suppresses an immediate second rotation.
	n.rotation.onSelfCollision("second sighting")
	require.Equal(t, rotated, n.SelfID())
	require.Equal(t, "second sighting", n.rotation.last.Load())
}

func TestMergePeerStateAppliesAndBumpsGenOnce(t *testing.T) {
	n := testNode(t)

	ctx := t.Context()

	// Local replica already holds a newer k1: the incoming copy must lose.
	_, err := n.db.MergeRemoteSetting(ctx,
		store.Setting{Key: "k1", Value: "newer", Version: 5, Writer: "node-a", UpdatedAt: time.Unix(0, 1)})
	require.NoError(t, err)

	incoming := tunnelfb.NodeStateInfo{
		ID: "peer-b",
		Settings: []tunnelfb.SettingEntry{
			{Key: "k1", Value: "stale", Version: 4, UpdatedAt: time.Unix(9, 0).UnixNano(), Writer: "node-b"},
			{Key: "user_occupied", Value: "true", Version: 7, UpdatedAt: time.Now().UnixNano(), Writer: "node-b"},
		},
	}

	n.plane.mergePeerState("peer-b", "127.0.0.1:4433", incoming)

	require.EqualValues(t, 2, n.gen.Load(), "one changed row must bump the generation exactly once")

	got, found, err := n.db.GetSetting(ctx, "k1")
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, "newer", got.Value, "older remote must not overwrite")

	got, found, err = n.db.GetSetting(ctx, "user_occupied")
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, "true", got.Value)
}

func TestMergePeerStateSkipsEmptyEntriesWithoutBump(t *testing.T) {
	n := testNode(t)

	n.plane.mergePeerState("peer-b", "127.0.0.1:4433", tunnelfb.NodeStateInfo{
		ID:       "peer-b",
		Settings: []tunnelfb.SettingEntry{{Key: "", Value: "poison", Version: 99, Writer: "node-b"}},
	})

	require.EqualValues(t, 1, n.gen.Load(), "no applied rows means no generation bump")
}

func TestCurrentStateCarriesConvergedSettings(t *testing.T) {
	n := testNode(t)

	ctx := t.Context()

	// A remote-originated setting merged in earlier must ride our announcements.
	_, err := n.db.MergeRemoteSetting(ctx,
		store.Setting{Key: "share_gpu", Value: "no", Version: 3, Writer: "node-c", UpdatedAt: time.Unix(0, 5)})
	require.NoError(t, err)

	state := n.CurrentState()

	require.Len(t, state.Settings, 1)
	require.Equal(t, "share_gpu", state.Settings[0].Key)
	require.Equal(t, "no", state.Settings[0].Value)
	require.Equal(t, uint64(3), state.Settings[0].Version)
	require.Equal(t, "node-c", state.Settings[0].Writer)
	require.Equal(t, int64(5), state.Settings[0].UpdatedAt)
}

// TestCurrentStateCacheServesConvergedSettings: the announcement snapshot is
// cached against Store.SettingsGen, so a converged table must not be
// re-read/rebuilt per gossip peer-tick, while a write still lands on the next
// announce. Backing-slice identity asserts the cache (not a fresh read).
func TestCurrentStateCacheServesConvergedSettings(t *testing.T) {
	n := testNode(t)

	ctx := t.Context()

	_, err := n.db.PutSetting(ctx, "share_gpu", "no", "node-a")
	require.NoError(t, err)

	state := n.CurrentState()
	require.Len(t, state.Settings, 1)

	again := n.CurrentState()
	require.Equal(t, &state.Settings[0], &again.Settings[0],
		"unchanged settings must ride the cached slice, not a fresh read")

	_, err = n.db.PutSetting(ctx, "routing.mode", "cluster", "node-a")
	require.NoError(t, err)

	got := n.CurrentState()
	require.Len(t, got.Settings, 2, "a new local write must invalidate the cache")
	require.Equal(t, "routing.mode", got.Settings[0].Key)
	require.Equal(t, "share_gpu", got.Settings[1].Key)
}

// TestWaitLoopsHonorsContext is the seam-2 regression: a loop that never
// drains must not stall the whole shutdown. WaitLoops returns when its ctx
// (the per-step closer budget) elapses, so later steps (store close, metrics)
// keep running instead of the process hanging.
func TestWaitLoopsHonorsContext(t *testing.T) {
	n := testNode(t)

	// A loop that never returns models a stuck syncLoop (e.g. a QUIC read that
	// ignored cancellation before the seam-1 fix).
	n.plane.wg.Go(func() {
		select {}
	})

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	start := time.Now()
	n.WaitLoops(ctx)
	elapsed := time.Since(start)

	require.LessOrEqual(t, elapsed, 500*time.Millisecond,
		"WaitLoops must return on ctx timeout, not hang on the stuck loop")
}

// TestWaitLoopsReturnsWhenAllLoopsDrain is the happy path: when every loop
// returns, WaitLoops returns without needing the ctx to expire.
func TestWaitLoopsReturnsWhenAllLoopsDrain(t *testing.T) {
	n := testNode(t)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	n.plane.wg.Go(func() {
		<-ctx.Done()
	})

	n.telemetry.wg.Go(func() {
		<-ctx.Done()
	})

	waitCtx, waitCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer waitCancel()

	cancel()

	start := time.Now()
	n.WaitLoops(waitCtx)
	elapsed := time.Since(start)

	require.Less(t, elapsed, 2*time.Second, "drained loops must not wait for the budget")
}

func TestSelfAddrNilLocalIPIsEmpty(t *testing.T) {
	n := testNode(t)

	require.Empty(t, n.SelfAddr(), "nil localIP source yields empty self address")
}
