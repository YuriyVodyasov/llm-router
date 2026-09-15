// Package membership keeps the local view of the cluster: a peer table fed
// by discovery announcements and enriched by QUIC state sync. The in-RAM
// table is the live truth; SQLite (store/) only holds a startup snapshot.
package membership

import (
	"cmp"
	"net"
	"slices"
	"sync"
	"time"

	"github.com/YuriyVodyasov/llm-router/internal/discovery"
	"github.com/YuriyVodyasov/llm-router/internal/tunnelfb"
)

// Failure detection defaults: a peer missing ~5 announcements is dead;
// long-silent entries are pruned to bound memory.
const (
	defaultPeerTimeout = 10 * time.Second
	pruneFactor        = 5
)

// Config configures the peer table.
type Config struct {
	SelfID      string
	PeerTimeout time.Duration // > 0 overrides defaultPeerTimeout
}

func (c Config) timeout() time.Duration {
	if c.PeerTimeout > 0 {
		return c.PeerTimeout
	}

	return defaultPeerTimeout
}

// Peer is one cluster member as seen from this node.
type Peer struct {
	ID       string
	Addr     string // host:port of the peer's QUIC listener
	Gen      uint64 // highest generation observed
	LastSeen time.Time

	// State is the full NodeState from state sync; nil until first sync.
	State *tunnelfb.NodeStateInfo

	// RTTMs is the smoothed state-sync round-trip in whole ms; 0 means never measured.
	RTTMs uint32

	// stateAppliedAt and loadObservedAt record when State / the load trio were
	// last refreshed; comparing them decides whose load numbers are fresher on a
	// same-generation re-announcement.
	stateAppliedAt time.Time
	loadObservedAt time.Time
}

// Table is a thread-safe peer table.
type Table struct {
	mu      sync.RWMutex
	selfID  string
	timeout time.Duration
	peers   map[string]*Peer

	// alive caches the pre-sorted Alive() snapshot so the per-request routing
	// view never re-sorts. It is invalidated by every mutation and rebuilt when
	// older than timeout/2 (silence can expire without a mutation); the returned
	// slice is shared between concurrent calls — treat it as read-only.
	alive   []Peer
	aliveAt time.Time
}

// New creates an empty table.
func New(cfg Config) *Table {
	return &Table{
		mu:      sync.RWMutex{},
		selfID:  cfg.SelfID,
		timeout: cfg.timeout(),
		peers:   make(map[string]*Peer),
		alive:   nil,
		aliveAt: time.Time{},
	}
}

// ObserveAnnouncement records discovery contact. A lower gen in a late packet
// is ignored, but contact still proves liveness. Returns true when the peer is
// not yet fully synced (brand-new entry or State == nil), signaling that an
// immediate state exchange is worthwhile.
func (t *Table) ObserveAnnouncement(announcement discovery.Announcement, now time.Time) bool {
	if announcement.NodeID == "" || announcement.NodeID == t.selfID {
		return false
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	peer := t.peers[announcement.NodeID]
	if peer == nil {
		peer = new(Peer)
		peer.ID = announcement.NodeID

		t.peers[announcement.NodeID] = peer
	}

	if announcement.Addr != "" && peer.Addr != announcement.Addr {
		peer.Addr = announcement.Addr
	}

	if announcement.Gen > peer.Gen {
		peer.Gen = announcement.Gen
	}

	peer.LastSeen = now

	t.markDirty()

	return peer.State == nil
}

// ApplyNodeState merges a full QUIC state. Unknown peers are registered on the
// spot (the sync connection proves both existence and address); stale
// generations do not overwrite newer state; on a same-generation
// re-announcement a fresher piggybacked load wins over the announced numbers.
//
// The dialable address comes from discovery (advertised QUIC port); an inbound
// connection's remote port is ephemeral, so only its host part may refresh the
// stored address (a node that changed networks).
func (t *Table) ApplyNodeState(peerID, addr string, state tunnelfb.NodeStateInfo, gen uint64, now time.Time) bool {
	if peerID == "" || peerID == t.selfID {
		return false
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	peer := t.peers[peerID]
	if peer == nil {
		peer = new(Peer)
		peer.ID = peerID

		t.peers[peerID] = peer
	}

	peer.Addr = mergeAddr(peer.Addr, addr)

	if gen >= peer.Gen {
		stateCopy := state

		// Same-generation re-announcement: the announced load is up to a
		// sync interval stale, so a fresher piggybacked observation wins.
		if gen == peer.Gen && peer.State != nil && peer.loadObservedAt.After(peer.stateAppliedAt) {
			stateCopy.LoadPercent = peer.State.LoadPercent
			stateCopy.Inflight = peer.State.Inflight
			stateCopy.Queue = peer.State.Queue
		}

		peer.State = &stateCopy
		peer.Gen = gen
		peer.stateAppliedAt = now
	}

	peer.LastSeen = now

	t.markDirty()

	return true
}

// ObserveLoad applies load piggybacked on a data-plane response: fresher than
// gen-based sync, it does not bump the generation (no sync storms). It also
// proves liveness.
func (t *Table) ObserveLoad(peerID string, loadPercent uint8, inflight, queue uint32, now time.Time) {
	if peerID == "" || peerID == t.selfID {
		return
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	peer := t.peers[peerID]
	if peer == nil || peer.State == nil {
		return // nothing to refresh yet — state sync fills it in later
	}

	stateCopy := *peer.State
	stateCopy.LoadPercent = loadPercent
	stateCopy.Inflight = inflight
	stateCopy.Queue = queue

	peer.State = &stateCopy
	peer.loadObservedAt = now
	peer.LastSeen = now

	t.markDirty()
}

// rttEWMANum / rttEWMDen weight the exponential moving average: new sample
// counts for 1/4, the previous value keeps 3/4 — enough smoothing to ignore
// single jitter spikes, fast enough to track real shifts within a few ticks.
const (
	rttEWMANum = 1
	rttEWMDen  = 4

	// rttUnknownSentinel is the zero value meaning "never measured".
	rttUnknownSentinel uint32 = 0
)

// SetSelfID swaps the local node id (runtime identity rotation after a
// twin was detected); thread-safe like every other mutation.
func (t *Table) SetSelfID(id string) {
	t.mu.Lock()
	defer t.mu.Unlock()

	t.selfID = id
}

// ObserveRTT records a successful state-sync round-trip as a smoothed
// millisecond value. Unknown peers are ignored; failures never reach this
// method (they say nothing about latency).
func (t *Table) ObserveRTT(peerID string, rtt time.Duration) {
	if peerID == "" || peerID == t.selfID || rtt <= 0 {
		return
	}

	// A positive sub-ms sample rounds to 0 ms, colliding with rttUnknownSentinel;
	// floor at 1 so a real reading never reads as "unknown" and the EWMA cannot
	// drift the average back to the sentinel.
	//nolint:gosec // rtt > 0 is guarded; the cast only truncates large values, which max(..., 1) floors
	sample := max(uint32(rtt.Milliseconds()), 1)

	t.mu.Lock()
	defer t.mu.Unlock()

	peer := t.peers[peerID]
	if peer == nil {
		return
	}

	switch peer.RTTMs {
	case rttUnknownSentinel:
		peer.RTTMs = sample // a positive measurement must not read as "unknown"
	default:
		peer.RTTMs = peer.RTTMs*(rttEWMDen-rttEWMANum)/rttEWMDen + sample*rttEWMANum/rttEWMDen
	}

	t.markDirty()
}

// mergeAddr keeps the stored dialable address, refreshing only the host part
// when an observation reports a different one; an empty side takes the other
// wholesale.
func mergeAddr(current, observed string) string {
	if observed == "" {
		return current
	}

	if current == "" {
		return observed
	}

	curHost, curPort, curErr := net.SplitHostPort(current)
	obsHost, _, obsErr := net.SplitHostPort(observed)

	if curErr != nil || obsErr != nil || curHost == obsHost {
		return current
	}

	return net.JoinHostPort(obsHost, curPort)
}

// Alive returns reachable peers sorted by ID (restored-but-never-contacted
// entries are excluded). The returned slice is the cached snapshot — shared and
// read-only.
func (t *Table) Alive(now time.Time) []Peer {
	t.mu.RLock()

	if t.alive != nil && now.Sub(t.aliveAt) <= t.timeout/2 {
		snap := t.alive
		t.mu.RUnlock()

		return snap
	}

	t.mu.RUnlock()

	t.mu.Lock()
	defer t.mu.Unlock()

	if t.alive != nil && now.Sub(t.aliveAt) <= t.timeout/2 {
		return t.alive
	}

	t.alive = t.snapshotAlive(now)
	t.aliveAt = now

	return t.alive
}

// Dead returns known-but-silent peers sorted by ID (console/debug aid).
func (t *Table) Dead(now time.Time) []Peer {
	return t.filter(func(p *Peer, silentFor time.Duration) bool {
		return p.LastSeen.IsZero() || silentFor > t.timeout
	}, now)
}

// Prune hard-deletes entries silent for pruneFactor × timeout.
func (t *Table) Prune(now time.Time) int {
	t.mu.Lock()
	defer t.mu.Unlock()

	pruned := 0

	for id, peer := range t.peers {
		silentFor := now.Sub(peer.LastSeen)

		if peer.LastSeen.IsZero() || silentFor <= t.timeout*pruneFactor {
			continue
		}

		delete(t.peers, id)

		pruned++
	}

	t.markDirty()

	return pruned
}

// Len returns the number of tracked entries, alive or not.
func (t *Table) Len() int {
	t.mu.RLock()
	defer t.mu.RUnlock()

	return len(t.peers)
}

// markDirty invalidates the cached Alive snapshot. Callers hold mu.
func (t *Table) markDirty() {
	t.alive = nil
	t.aliveAt = time.Time{}
}

// snapshotAlive builds the sorted Alive snapshot from the current table.
// Callers hold the table's write lock.
func (t *Table) snapshotAlive(now time.Time) []Peer {
	out := make([]Peer, 0, len(t.peers))

	for _, peer := range t.peers {
		silentFor := now.Sub(peer.LastSeen)
		if peer.LastSeen.IsZero() || silentFor > t.timeout {
			continue
		}

		out = append(out, *peer)
	}

	slices.SortFunc(out, func(x, y Peer) int {
		return cmp.Compare(x.ID, y.ID)
	})

	return out
}

func (t *Table) filter(keep func(*Peer, time.Duration) bool, now time.Time) []Peer {
	t.mu.RLock()
	defer t.mu.RUnlock()

	out := make([]Peer, 0, len(t.peers))

	for _, peer := range t.peers {
		silentFor := now.Sub(peer.LastSeen)
		if keep(peer, silentFor) {
			out = append(out, *peer)
		}
	}

	slices.SortFunc(out, func(x, y Peer) int {
		return cmp.Compare(x.ID, y.ID)
	})

	return out
}
