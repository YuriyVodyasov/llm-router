package cluster

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/YuriyVodyasov/llm-router/internal/discovery"
	"github.com/YuriyVodyasov/llm-router/internal/membership"
	"github.com/YuriyVodyasov/llm-router/internal/metrics"
	"github.com/YuriyVodyasov/llm-router/internal/ollama"
	"github.com/YuriyVodyasov/llm-router/internal/store"
	"github.com/YuriyVodyasov/llm-router/internal/tunnelfb"
)

// Cluster loop cadence.
const (
	syncInterval     = 5 * time.Second
	snapshotInterval = 30 * time.Second
	modelsInterval   = 15 * time.Second

	// peerSyncTimeout bounds a single state-sync dial: a black-holed peer
	// must not stall the remaining peers of the tick.
	peerSyncTimeout = 3 * time.Second
)

// syncConcurrentCap bounds parallel peer syncs within one tick.
const syncConcurrentCap = 8

// syncerIface is the slice of the state syncer the plane uses. *membership.Syncer
// satisfies it; tests substitute a fake.
type syncerIface interface {
	SyncWith(ctx context.Context, peerAddr string) error
}

// defaultNewTicker is the production tick source: a real ticker.
func defaultNewTicker(d time.Duration) (<-chan time.Time, func()) {
	t := time.NewTicker(d)

	return t.C, t.Stop
}

// planeConfig wires the control-plane loops to the shared runtime state.
type planeConfig struct {
	table         *membership.Table
	syncer        syncerIface
	db            *store.Store
	selfID        func() string
	gen           func() uint64
	bump          func()
	ollamaURL     string
	quicPort      int
	broadcastPort int
}

// plane owns the control-plane loops (discovery, state sync, peer snapshot
// persistence, local model registry) plus the sync-facing settings merge.
// Discovery restarts are its lifecycle: twin recovery re-runs the loop.
//
//nolint:containedctx // clusterCtx is needed to restart discovery after rotation
type plane struct {
	cfg planeConfig

	wg sync.WaitGroup

	// mu guards clusterCtx/discCancel/stopped: Serve writes them once,
	// restartDiscovery reads and replaces them from the QUIC handler goroutine
	// (twin recovery). Held across wg.Go so a restart racing WaitLoops cannot
	// add to the WaitGroup while it is waited on.
	mu sync.Mutex

	// clusterCtx is the loops' parent context; non-nil only after Serve, which
	// is what discovery restart keys off (unit tests never start the loops).
	clusterCtx context.Context
	discCancel context.CancelFunc

	// stopped is set by stop() before the loops drain: restartDiscovery
	// becomes a no-op so a rotation racing shutdown cannot launch a loop
	// that outlives the store close.
	stopped bool

	// launchDiscovery starts one discovery loop; the default runs the real
	// mDNS/broadcast transports, tests substitute a stub.
	launchDiscovery func(ctx context.Context)

	// serveDiscovery is the transport behind discoveryLoop; tests substitute a
	// fake so no mDNS/broadcast traffic happens in unit tests.
	serveDiscovery func(ctx context.Context, cfg discovery.Config, handler func(discovery.Announcement))

	// newTicker is the tick source for the loops; tests substitute a fake so
	// ticks are driven deterministically instead of waiting on real cadence.
	newTicker func(d time.Duration) (<-chan time.Time, func())

	// kickSync wakes syncLoop for an immediate pass: a discovery announcement
	// of a not-yet-synced peer triggers it so the peer becomes routable on
	// first contact. Buffered size 1 — a burst of announcements collapses
	// into one non-blocking kick.
	kickSync chan struct{}

	// models holds this node's local registry (polled from Ollama /api/tags).
	models atomic.Value // []tunnelfb.ModelEntry
}

func newPlane(cfg planeConfig) *plane {
	planeInstance := &plane{
		cfg:             cfg,
		wg:              sync.WaitGroup{},
		mu:              sync.Mutex{},
		clusterCtx:      nil,
		discCancel:      nil,
		stopped:         false,
		launchDiscovery: nil,
		serveDiscovery:  nil,
		newTicker:       nil,
		kickSync:        make(chan struct{}, 1),
		models:          atomic.Value{},
	}

	// launchDiscovery must reference the constructed plane (its method value),
	// so it is wired after the literal; tests replace it with a stub.
	planeInstance.launchDiscovery = planeInstance.discoveryLoop
	planeInstance.serveDiscovery = discovery.Serve
	planeInstance.newTicker = defaultNewTicker

	return planeInstance
}

// Serve starts the plane's background loops, tracked in wg so shutdown can
// wait for them before Node closes the store. Discovery gets its own
// cancelable child context that restartDiscovery swaps out on rotation.
func (p *plane) Serve(ctx context.Context) {
	discCtx, cancel := context.WithCancel(ctx)

	p.mu.Lock()
	p.clusterCtx = ctx
	p.discCancel = cancel
	p.mu.Unlock()

	p.wg.Go(func() { p.launchDiscovery(discCtx) })
	p.wg.Go(func() { p.modelsLoop(ctx) })
	p.wg.Go(func() { p.syncLoop(ctx) })
	p.wg.Go(func() { p.snapshotLoop(ctx) })
}

// stop marks the plane as shutting down: restartDiscovery becomes a no-op so
// a rotation racing shutdown cannot launch a loop that outlives the store
// close.
func (p *plane) stop() {
	p.mu.Lock()
	p.stopped = true
	p.mu.Unlock()
}

// restartDiscovery swaps the discovery loop for one announcing the current
// SelfID; used after runtime identity rotation.
func (p *plane) restartDiscovery() {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.stopped || p.clusterCtx == nil {
		return // loops never started, or already draining — no-op
	}

	p.discCancel() // old loop unwinds on its context

	ctx, cancel := context.WithCancel(p.clusterCtx)

	p.discCancel = cancel

	p.wg.Go(func() {
		p.launchDiscovery(ctx)
	})
}

func (p *plane) discoveryLoop(ctx context.Context) {
	p.serveDiscovery(ctx, discovery.Config{
		NodeID:        p.cfg.selfID(),
		QUICPort:      p.cfg.quicPort,
		Gen:           p.cfg.gen,
		Period:        0, // default
		BroadcastPort: p.cfg.broadcastPort,
		MDNS:          true,
	}, func(announcement discovery.Announcement) {
		needsSync := p.cfg.table.ObserveAnnouncement(announcement, time.Now())
		if needsSync {
			p.kick() // dial a brand-new / unsynced peer now, not on the next sync tick
		}
	})
}

// kick wakes syncLoop for an immediate pass without blocking: if a kick is
// already pending it is collapsed into a single pending signal.
func (p *plane) kick() {
	select {
	case p.kickSync <- struct{}{}:
	default:
	}
}

// modelsSnapshot returns the local model registry snapshot.
func (p *plane) modelsSnapshot() []tunnelfb.ModelEntry {
	models, _ := p.models.Load().([]tunnelfb.ModelEntry)

	return models
}

// modelsLoop keeps the local registry fresh; a change bumps the generation so
// peers pick the new list up through state sync.
func (p *plane) modelsLoop(ctx context.Context) {
	ticks, stopTicks := p.newTicker(modelsInterval)
	defer stopTicks()

	p.refreshModels(ctx)

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticks:
			p.refreshModels(ctx)
		}
	}
}

func (p *plane) refreshModels(ctx context.Context) {
	fetched, fetchErr := ollama.Models(ctx, p.cfg.ollamaURL)
	if fetchErr != nil {
		slog.Warn("cluster: fetch local models", "error", fetchErr)

		return
	}

	old := p.modelsSnapshot()

	same := len(old) == len(fetched) && slices.EqualFunc(old, fetched, func(x, y tunnelfb.ModelEntry) bool {
		return x.Name == y.Name && x.Size == y.Size
	})
	if same {
		return
	}

	p.models.Store(fetched)
	p.cfg.bump()

	slog.Info("cluster: local models updated", "entries", len(fetched), "generation", p.cfg.gen())
}

// syncLoop dials every alive peer periodically; failures are logged and
// retried on the next tick. A discovery kick of an unsynced peer runs the same
// pass immediately. Cached QUIC connections reuse the dialed peer across ticks.
func (p *plane) syncLoop(ctx context.Context) {
	ticks, stopTicks := p.newTicker(syncInterval)
	defer stopTicks()

	p.syncOnce(ctx)

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticks:
			p.syncOnce(ctx)
		case <-p.kickSync:
			p.syncOnce(ctx)
		}
	}
}

func (p *plane) syncOnce(ctx context.Context) {
	peers := p.cfg.table.Alive(time.Now())

	syncGroup, groupCtx := errgroup.WithContext(ctx)
	syncGroup.SetLimit(syncConcurrentCap)

	for i := range peers {
		peer := &peers[i]

		if peer.Addr == "" {
			continue // seen via control stream only, nothing to dial yet
		}

		syncGroup.Go(func() error {
			// Per-peer budget, not per-tick: every peer gets the full window
			// even when an earlier one timed out.
			peerCtx, cancel := context.WithTimeout(groupCtx, peerSyncTimeout)

			started := time.Now()

			err := p.cfg.syncer.SyncWith(peerCtx, peer.Addr)

			cancel()

			if err != nil {
				metrics.ControlSyncFailures.Inc()
				slog.Warn("cluster: sync failed",
					"peer", peer.ID,
					"addr", peer.Addr,
					"reason", syncFailureReason(err),
					"error", err,
				)

				return nil // don't abort other peers
			}

			p.cfg.table.ObserveRTT(peer.ID, time.Since(started)) // feeds RTT tie-breaking in the router

			return nil
		})
	}

	// No per-tick snapshot: snapshotLoop saves at startup and every
	// snapshotInterval, and a full ReplacePeers on every 5 s tick would churn
	// the startup cache needlessly.
	_ = syncGroup.Wait() // all errors are logged and swallowed
}

// syncFailureReason classifies a control-plane sync error for logs: bounded
// (safe as a log field) and exists so benign per-peer timeouts (the P0-B
// trigger) are distinguishable from real failures without dropping the shared
// QUIC connection.
func syncFailureReason(err error) string {
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, membership.ErrNoPeerState):
		return "protocol"
	default:
		return "error"
	}
}

func (p *plane) snapshotLoop(ctx context.Context) {
	ticks, stopTicks := p.newTicker(snapshotInterval)
	defer stopTicks()

	p.saveSnapshot(ctx)

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticks:
			p.cfg.table.Prune(time.Now())
			p.saveSnapshot(ctx)
		}
	}
}

func (p *plane) saveSnapshot(ctx context.Context) {
	err := p.cfg.db.ReplacePeers(ctx, p.cfg.table.Snapshots(time.Now()))
	if err != nil {
		slog.Warn("cluster: save snapshot", "error", err)
	}
}

// mergeBudget bounds a single settings merge on the control-stream path:
// the merge must not block the incoming stream past the shutdown budget.
const mergeBudget = 5 * time.Second

// mergePeerState is the Syncer.OnPeerState hook: it folds replicated cluster
// settings from a peer's state into the local DB last-writer-wins. Any change
// bumps the generation once, so our next announcement carries the converged
// view and gossip terminates.
func (p *plane) mergePeerState(ctx context.Context, peerID, _ string, state tunnelfb.NodeStateInfo) {
	ctx, cancel := context.WithTimeout(ctx, mergeBudget)
	defer cancel()

	remotes := make([]store.Setting, 0, len(state.Settings))

	for _, entry := range state.Settings {
		if entry.Key == "" {
			continue // malformed entry — skip rather than poison the table
		}

		remotes = append(remotes, store.Setting{
			Key:       entry.Key,
			Value:     entry.Value,
			Version:   entry.Version,
			Writer:    entry.Writer,
			UpdatedAt: time.Unix(0, entry.UpdatedAt),
		})
	}

	changed, err := p.cfg.db.MergeRemoteSettings(ctx, remotes)
	if err != nil {
		slog.Warn("cluster: merge settings", "peer", peerID, "error", err)

		return
	}

	if changed > 0 {
		p.cfg.bump()
		slog.Info("cluster: settings merged", "changed", changed, "peer", peerID, "generation", p.cfg.gen())
	}
}
