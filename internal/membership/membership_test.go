package membership

import (
	"fmt"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/YuriyVodyasov/llm-router/internal/discovery"
	"github.com/YuriyVodyasov/llm-router/internal/store"
	"github.com/YuriyVodyasov/llm-router/internal/tunnelfb"
)

func baseTime() time.Time {
	return time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
}

func stateFor(hostname string) tunnelfb.NodeStateInfo {
	return tunnelfb.NodeStateInfo{
		ID:       "peer-1",
		Hostname: hostname,
		GPU:      "RTX 4090",
		Models:   []tunnelfb.ModelEntry{{Name: "llama3.2", Size: 2_000_000_000}},
	}
}

func TestObserveCreatesAndRefreshesPeer(t *testing.T) {
	tbl := New(Config{SelfID: "self"})
	now := baseTime()

	tbl.ObserveAnnouncement(discovery.Announcement{NodeID: "peer-1", Port: 4433, Gen: 3}, now)

	assert.Equal(t, 1, tbl.Len())

	later := now.Add(time.Second)

	tbl.ObserveAnnouncement(discovery.Announcement{NodeID: "peer-1", Port: 4433, Gen: 5}, later)

	alive := tbl.Alive(later)
	require.Len(t, alive, 1)
	assert.Equal(t, uint64(5), alive[0].Gen, "gen must grow")
}

func TestObserveIgnoresSelfAndEmpty(t *testing.T) {
	tbl := New(Config{SelfID: "self"})

	tbl.ObserveAnnouncement(discovery.Announcement{NodeID: "self", Port: 4433, Gen: 9}, baseTime())
	tbl.ObserveAnnouncement(discovery.Announcement{NodeID: "", Port: 4433}, baseTime())

	assert.Zero(t, tbl.Len())
}

func TestObserveReturnFlagsPeerNeedingSync(t *testing.T) {
	tbl := New(Config{SelfID: "self"})
	now := baseTime()

	// Brand-new peer -> needs sync.
	assert.True(t, tbl.ObserveAnnouncement(
		discovery.Announcement{NodeID: "peer-1", Port: 4433, Gen: 3}, now),
		"new peer must be flagged for an immediate sync")

	// Still unsynced (State == nil) -> repeat announcements keep the flag.
	assert.True(t, tbl.ObserveAnnouncement(
		discovery.Announcement{NodeID: "peer-1", Port: 4433, Gen: 4}, now.Add(time.Second)),
		"unsynced peer must keep requesting a sync")

	// After a full state sync lands, no more kick.
	tbl.ApplyNodeState("peer-1", "10.0.0.9:4433", stateFor("gpu"), 5, now.Add(2*time.Second))
	assert.False(t, tbl.ObserveAnnouncement(
		discovery.Announcement{NodeID: "peer-1", Port: 4433, Gen: 5}, now.Add(3*time.Second)),
		"synced peer must not be flagged")

	// Own id and empty id are never flagged even when unknown.
	assert.False(t, tbl.ObserveAnnouncement(
		discovery.Announcement{NodeID: "self", Port: 4433}, now))
	assert.False(t, tbl.ObserveAnnouncement(discovery.Announcement{}, now))
}

func TestAliveRespectsTimeout(t *testing.T) {
	tbl := New(Config{SelfID: "self", PeerTimeout: 10 * time.Second})
	start := baseTime()

	tbl.ObserveAnnouncement(discovery.Announcement{NodeID: "peer-1", Port: 4433, Gen: 1}, start)

	assert.Len(t, tbl.Alive(start.Add(5*time.Second)), 1)
	assert.Empty(t, tbl.Alive(start.Add(11*time.Second)), "silent peer must leave Alive")
	assert.Len(t, tbl.Dead(start.Add(11*time.Second)), 1)

	tbl.ObserveAnnouncement(discovery.Announcement{NodeID: "peer-1", Port: 4433, Gen: 2}, start.Add(12*time.Second))

	assert.Len(t, tbl.Alive(start.Add(13*time.Second)), 1, "contact revives the peer")
}

func TestPruneRemovesLongSilentPeers(t *testing.T) {
	tbl := New(Config{SelfID: "self", PeerTimeout: time.Second})
	start := baseTime()

	tbl.ObserveAnnouncement(discovery.Announcement{NodeID: "gone", Port: 1, Gen: 1}, start)
	tbl.ObserveAnnouncement(discovery.Announcement{NodeID: "fresh", Port: 2, Gen: 1}, start.Add(4*time.Second))

	pruned := tbl.Prune(start.Add(6 * time.Second)) // gone: silent 6s > timeout*5

	assert.Equal(t, 1, pruned)
	assert.Zero(t, tbl.Len()-1, "fresh must stay")

	dead := tbl.Dead(start.Add(6 * time.Second))

	names := make([]string, 0, len(dead))

	for _, p := range dead {
		names = append(names, p.ID)
	}

	assert.NotContains(t, names, "gone")
}

func TestApplyNodeStateStoresFullState(t *testing.T) {
	tbl := New(Config{SelfID: "self"})
	now := baseTime()

	ok := tbl.ApplyNodeState("peer-1", "10.0.0.5:4433", stateFor("gpu-box"), 7, now)
	require.True(t, ok)

	alive := tbl.Alive(now)
	require.Len(t, alive, 1)
	require.NotNil(t, alive[0].State)
	assert.Equal(t, "gpu-box", alive[0].State.Hostname)
	assert.Equal(t, uint64(7), alive[0].Gen)
}

func TestApplyNodeStateRejectsStaleGeneration(t *testing.T) {
	tbl := New(Config{SelfID: "self"})
	now := baseTime()

	require.True(t, tbl.ApplyNodeState("peer-1", "a:1", stateFor("new"), 10, now))

	stale := stateFor("old")

	require.True(t, tbl.ApplyNodeState("peer-1", "a:1", stale, 9, now.Add(time.Second)))

	peer := tbl.Alive(now.Add(time.Second))[0]
	require.NotNil(t, peer.State)
	assert.Equal(t, "new", peer.State.Hostname, "state must not regress")
	assert.Equal(t, uint64(10), peer.Gen)
}

func TestApplyUnknownPeerRegistersIt(t *testing.T) {
	tbl := New(Config{SelfID: "self"})

	ok := tbl.ApplyNodeState("synced-peer", "b:2", stateFor("x"), 1, baseTime())

	require.True(t, ok)
	assert.Len(t, tbl.Alive(baseTime()), 1)
}

func TestInboundContactKeepsDiscoveryPort(t *testing.T) {
	tbl := New(Config{SelfID: "self"})
	now := baseTime()

	// Discovery announced the peer with its advertised QUIC port.
	tbl.ObserveAnnouncement(
		discovery.Announcement{NodeID: "peer-1", Port: 4433, Gen: 1, Addr: "10.0.0.5:4433"},
		now,
	)

	// The inbound sync connection's remote port is ephemeral.
	tbl.ApplyNodeState("peer-1", "10.0.0.5:51234", stateFor("x"), 2, now.Add(time.Second))

	alive := tbl.Alive(now.Add(time.Second))
	require.Len(t, alive, 1)
	assert.Equal(t, "10.0.0.5:4433", alive[0].Addr,
		"inbound connection must not clobber the advertised port")
}

func TestInboundContactUpdatesRoamedIP(t *testing.T) {
	tbl := New(Config{SelfID: "self"})
	now := baseTime()

	tbl.ObserveAnnouncement(
		discovery.Announcement{NodeID: "peer-1", Port: 4433, Gen: 1, Addr: "10.0.0.5:4433"},
		now,
	)

	// The same node now answers from a different network.
	tbl.ApplyNodeState("peer-1", "10.9.9.9:51234", stateFor("x"), 2, now.Add(time.Second))

	alive := tbl.Alive(now.Add(time.Second))
	require.Len(t, alive, 1)
	assert.Equal(t, "10.9.9.9:4433", alive[0].Addr,
		"new IP must be adopted while keeping the advertised port")
}

func TestSnapshotsAndRestoreRoundTrip(t *testing.T) {
	tbl := New(Config{SelfID: "self"})
	now := baseTime()

	tbl.ApplyNodeState("peer-a", "a:1", stateFor("nodeA"), 3, now)
	tbl.ObserveAnnouncement(discovery.Announcement{NodeID: "peer-b", Port: 4000, Gen: 8}, now)

	snaps := tbl.Snapshots(now)
	require.Len(t, snaps, 2)

	restored := New(Config{SelfID: "self"})
	restored.RestoreFromSnapshots(snaps)

	assert.Equal(t, 2, restored.Len())

	// Restored peers are known but NOT alive until re-contacted.
	assert.Empty(t, restored.Alive(now))
	assert.Len(t, restored.Dead(now), 2)

	// A single contact revives a restored peer with its cached state.
	restored.ObserveAnnouncement(
		discovery.Announcement{NodeID: "peer-b", Port: 4000, Gen: 8},
		now.Add(time.Second),
	)

	alive := restored.Alive(now.Add(time.Second))
	require.Len(t, alive, 1)
	assert.Equal(t, "peer-b", alive[0].ID)

	byID := restored.Snapshots(now.Add(time.Second))
	require.Len(t, byID, 1)
	assert.Equal(t, uint64(8), byID[0].Gen)
}

func TestConcurrentAccess(t *testing.T) {
	tbl := New(Config{SelfID: "self", PeerTimeout: time.Minute})
	start := baseTime()

	var wg sync.WaitGroup

	for worker := range 8 {
		wg.Go(func() {
			for i := range 50 {
				id := "peer-" + strconv.Itoa(worker*100+i%100)

				tbl.ObserveAnnouncement(
					discovery.Announcement{NodeID: id, Port: i + 1, Gen: uint64(i)},
					start.Add(time.Duration(i)*time.Millisecond),
				)
				tbl.ApplyNodeState(id, "h:1", stateFor(id), uint64(i), start)
				tbl.Alive(start)
				tbl.Prune(start)
			}
		})
	}

	wg.Wait()

	assert.Positive(t, tbl.Len())
}

func TestApplyNodeStateKeepsFresherPiggybackLoadOnSameGen(t *testing.T) {
	tbl := New(Config{SelfID: "self"})
	t0 := baseTime()

	require.True(t, tbl.ApplyNodeState("peer-1", "h:4433",
		tunnelfb.NodeStateInfo{ID: "peer-1", Hostname: "box", LoadPercent: 30}, 5, t0))

	// Active traffic: a response piggybacks fresher tunnel load.
	tbl.ObserveLoad("peer-1", 80, 4, 2, t0.Add(time.Second))

	// The same-generation re-announcement (sync tick) must not roll the
	// load trio back to the stale announced numbers...
	reapply := tunnelfb.NodeStateInfo{ID: "peer-1", Hostname: "box-renamed", LoadPercent: 30}
	require.True(t, tbl.ApplyNodeState("peer-1", "h:4433", reapply, 5, t0.Add(2*time.Second)))

	alive := tbl.Alive(t0.Add(2 * time.Second))
	require.Len(t, alive, 1)

	assert.Equal(t, uint8(80), alive[0].State.LoadPercent)
	assert.Equal(t, uint32(4), alive[0].State.Inflight)
	assert.Equal(t, uint32(2), alive[0].State.Queue)
	// ...while the rest of the state still refreshes.
	assert.Equal(t, "box-renamed", alive[0].State.Hostname)
}

func TestApplyNodeStateNewerGenSupersedesObservation(t *testing.T) {
	tbl := New(Config{SelfID: "self"})
	t0 := baseTime()

	require.True(t, tbl.ApplyNodeState("peer-1", "h:4433",
		tunnelfb.NodeStateInfo{ID: "peer-1", LoadPercent: 30}, 5, t0))

	tbl.ObserveLoad("peer-1", 80, 4, 2, t0.Add(time.Second))

	// A bumped generation means the peer re-declared itself: its numbers
	// are authoritative regardless of older observations.
	next := tunnelfb.NodeStateInfo{ID: "peer-1", LoadPercent: 35}
	require.True(t, tbl.ApplyNodeState("peer-1", "h:4433", next, 6, t0.Add(2*time.Second)))

	alive := tbl.Alive(t0.Add(2 * time.Second))
	require.Len(t, alive, 1)

	assert.Equal(t, uint8(35), alive[0].State.LoadPercent)
}

func TestAnnouncementRefreshesLoadAfterTrafficStops(t *testing.T) {
	tbl := New(Config{SelfID: "self"})
	t0 := baseTime()

	require.True(t, tbl.ApplyNodeState("peer-1", "h:4433",
		tunnelfb.NodeStateInfo{ID: "peer-1", LoadPercent: 30}, 5, t0))

	tbl.ObserveLoad("peer-1", 80, 4, 0, t0.Add(time.Second))

	// First same-gen tick keeps the observation (it is still the freshest).
	require.True(t, tbl.ApplyNodeState("peer-1", "h:4433",
		tunnelfb.NodeStateInfo{ID: "peer-1", LoadPercent: 30}, 5, t0.Add(2*time.Second)))

	// Traffic went silent; the next tick's announcement is now newer than
	// the last observation and takes over — the natural decay path.
	require.True(t, tbl.ApplyNodeState("peer-1", "h:4433",
		tunnelfb.NodeStateInfo{ID: "peer-1", LoadPercent: 30}, 5, t0.Add(7*time.Second)))

	alive := tbl.Alive(t0.Add(7 * time.Second))
	require.Len(t, alive, 1)

	assert.Equal(t, uint8(30), alive[0].State.LoadPercent)
	assert.Zero(t, alive[0].State.Inflight)
}

func TestObserveRTTSmoothsAndRequiresKnownPeer(t *testing.T) {
	tbl := New(Config{SelfID: "self"})
	now := baseTime()

	tbl.ApplyNodeState("peer-1", "h:4433", stateFor("box"), 3, now)

	// Unknown peers are ignored silently.
	tbl.ObserveRTT("ghost", 50*time.Millisecond)

	tbl.ObserveRTT("peer-1", 100*time.Millisecond)
	tbl.ObserveRTT("peer-1", 200*time.Millisecond) // EWMA keeps 3/4 of the old value

	for _, peer := range tbl.Alive(now.Add(time.Second)) {
		if peer.ID == "peer-1" {
			assert.EqualValues(t, 125, peer.RTTMs, "100*3/4 + 200*1/4")
		}
	}

	// Sub-millisecond samples still read as measured, not as "unknown".
	fast := New(Config{SelfID: "self"})
	fast.ApplyNodeState("peer-1", "h:4433", stateFor("box"), 3, now)
	fast.ObserveRTT("peer-1", 100*time.Microsecond)

	for _, peer := range fast.Alive(now.Add(time.Second)) {
		assert.EqualValues(t, 1, peer.RTTMs)
	}
}

// TestObserveRTTRemainsMeasuredForSubMillisecondPeer is the P1-A regression:
// a LAN peer whose round trip is consistently under a millisecond must stay
// at the measured floor (1 ms) instead of oscillating 1 ↔ 0. A 0 value is the
// rttUnknownSentinel, so the collapse made a measured peer lose the router
// tiebreak to a peer that had never been measured.
func TestObserveRTTRemainsMeasuredForSubMillisecondPeer(t *testing.T) {
	tbl := New(Config{SelfID: "self"})
	now := baseTime()

	tbl.ApplyNodeState("lan-peer", "h:4433", stateFor("box"), 3, now)

	for range 20 {
		tbl.ObserveRTT("lan-peer", 400*time.Microsecond)
	}

	alive := tbl.Alive(now.Add(time.Second))
	require.Len(t, alive, 1)
	assert.EqualValues(t, 1, alive[0].RTTMs,
		"repeated sub-ms samples must stay at the measured floor, never the unknown sentinel")
}

func TestAliveCacheServesStableSnapshot(t *testing.T) {
	tbl := New(Config{SelfID: "self", PeerTimeout: time.Minute})
	now := baseTime()

	tbl.ObserveAnnouncement(discovery.Announcement{NodeID: "peer-b", Port: 2, Gen: 1}, now)
	tbl.ObserveAnnouncement(discovery.Announcement{NodeID: "peer-a", Port: 1, Gen: 1}, now)

	a := tbl.Alive(now.Add(1 * time.Second))
	b := tbl.Alive(now.Add(2 * time.Second))

	require.Len(t, a, 2)
	assert.Equal(t, "peer-a", a[0].ID, "snapshot must stay pre-sorted")
	assert.Same(t, &a[0], &b[0], "a request inside the cache window must reuse the snapshot")
}

func TestAliveCacheRebuildsAfterMutation(t *testing.T) {
	tbl := New(Config{SelfID: "self", PeerTimeout: time.Minute})
	now := baseTime()

	tbl.ObserveAnnouncement(discovery.Announcement{NodeID: "peer-1", Port: 1, Gen: 1}, now)

	first := tbl.Alive(now.Add(time.Second))
	require.Len(t, first, 1)

	// A state change inside the cache window must invalidate the snapshot.
	tbl.ApplyNodeState("peer-1", "h:4433", stateFor("box"), 2, now.Add(2*time.Second))

	second := tbl.Alive(now.Add(2 * time.Second))
	require.Len(t, second, 1)
	assert.NotSame(t, &first[0], &second[0], "a mutation must rebuild the snapshot")
	assert.Equal(t, "box", second[0].State.Hostname)
}

func TestAliveCacheRebuildsAfterSilenceExpires(t *testing.T) {
	tbl := New(Config{SelfID: "self", PeerTimeout: 10 * time.Second})
	start := baseTime()

	tbl.ObserveAnnouncement(discovery.Announcement{NodeID: "peer-1", Port: 1, Gen: 1}, start)

	assert.Len(t, tbl.Alive(start.Add(5*time.Second)), 1)

	// No mutation since the snapshot: leaving the liveness window is caused
	// by the passage of time alone, which the cache cannot observe — the
	// caller's now must force a rebuild and drop the silent peer.
	assert.Empty(t, tbl.Alive(start.Add(11*time.Second)),
		"time-based expiry must bypass the cache and drop the silent peer")
}

// BenchmarkAliveSnapshot documents the routing hot-path win: once the table
// is quiescent (no mutations), consecutive Alive reads must be allocation- and
// copy-free — before the cache these were a full-table copy + sort per call.
func BenchmarkAliveSnapshot(b *testing.B) {
	tbl := New(Config{SelfID: "self", PeerTimeout: time.Minute})
	start := baseTime()

	for i := range 8 {
		tbl.ApplyNodeState("peer-"+strconv.Itoa(i), "h:4433", stateFor("box"), 1, start)
	}

	b.ReportAllocs()
	b.ResetTimer()

	for range b.N {
		if aliveCount := len(tbl.Alive(start)); aliveCount != 8 {
			b.Fatalf("unexpected alive count: %d", aliveCount)
		}
	}
}

// TestAliveCacheIgnoresPayloadOnlyMutations pins the P2-R contract: a
// load/RTT observation on an already-alive peer must NOT rebuild the cached
// snapshot — only composition changes (a peer appearing or reviving) may.
func TestAliveCacheIgnoresPayloadOnlyMutations(t *testing.T) {
	tbl := New(Config{SelfID: "self", PeerTimeout: time.Minute})
	now := baseTime()

	tbl.ApplyNodeState("peer-1", "h:4433", stateFor("box"), 1, now)
	tbl.ObserveRTT("peer-1", 100*time.Millisecond)

	first := tbl.Alive(now.Add(time.Second))
	require.Len(t, first, 1)

	// Payload-only mutations inside the cache window must reuse the snapshot.
	tbl.ObserveLoad("peer-1", 90, 4, 2, now.Add(2*time.Second))
	tbl.ObserveRTT("peer-1", 120*time.Millisecond)

	second := tbl.Alive(now.Add(2 * time.Second))
	require.Len(t, second, 1)
	assert.Same(t, &first[0], &second[0],
		"payload-only mutations must not rebuild the snapshot")
}

// TestAliveCacheRebuildsOnRevive pins the composition-change side of the
// contract: a dead peer coming back via ObserveLoad must rebuild the snapshot
// so the revived peer is routable immediately, not after the freshness window.
func TestAliveCacheRebuildsOnRevive(t *testing.T) {
	tbl := New(Config{SelfID: "self", PeerTimeout: time.Second})
	now := baseTime()

	tbl.ApplyNodeState("peer-1", "h:4433", stateFor("box"), 1, now)

	// Expire the peer: past the liveness window, so Alive() drops it.
	stale := now.Add(2 * time.Second)
	assert.Empty(t, tbl.Alive(stale), "peer must be dead by then")

	// A fresh load observation proves the peer is alive again.
	tbl.ObserveLoad("peer-1", 50, 1, 0, stale.Add(time.Second))

	revived := tbl.Alive(stale.Add(time.Second))
	require.Len(t, revived, 1, "revived peer must be routable immediately")
	assert.Equal(t, "peer-1", revived[0].ID)
}

// TestRestoreFromSnapshotsConcurrentSetSelfID pins the P2-J contract: the
// selfID read in RestoreFromSnapshots must hold the table lock so a
// concurrent SetSelfID cannot tear it. Run under -race.
func TestRestoreFromSnapshotsConcurrentSetSelfID(_ *testing.T) {
	tbl := New(Config{SelfID: "self", PeerTimeout: time.Minute})
	snaps := []store.PeerSnapshot{
		{ID: "peer-1", Addr: "h:4433", Gen: 1},
		{ID: "peer-2", Addr: "h:4433", Gen: 1},
	}

	var wg sync.WaitGroup
	for i := range 4 {
		wg.Go(func() {
			tbl.SetSelfID(fmt.Sprintf("rot-%d", i))
		})
	}
	wg.Go(func() {
		for range 50 {
			tbl.RestoreFromSnapshots(snaps)
		}
	})
	wg.Wait()
}
