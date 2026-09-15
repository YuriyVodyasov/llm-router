package cluster

import (
	"context"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/YuriyVodyasov/llm-router/internal/discovery"
	"github.com/YuriyVodyasov/llm-router/internal/membership"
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
	// (firewall dropping packets) must not stall the remaining peers of the
	// tick.
	peerSyncTimeout = 3 * time.Second
)

// syncConcurrentCap bounds parallel peer syncs within one tick.
const syncConcurrentCap = 8

// planeConfig wires the control-plane loops to the shared runtime state.
type planeConfig struct {
	table         *membership.Table
	syncer        *membership.Syncer
	db            *store.Store
	selfID        func() string
	gen           func() uint64
	bump          func()
	ollamaURL     string
	quicPort      int
	broadcastPort int
}

// plane owns the control-plane loops plus the sync-facing settings merge.
// Discovery restarts are its lifecycle: twin recovery re-runs the loop so it
// announces the rotated id.
//
//nolint:containedctx // clusterCtx is needed to restart discovery after rotation
type plane struct {
	cfg planeConfig

	wg sync.WaitGroup

	// clusterCtx is non-nil only after Serve; discovery restart keys off it.
	clusterCtx context.Context
	discCancel context.CancelFunc

	// kickSync wakes syncLoop for an immediate pass; buffered (1) so a burst
	// collapses into one kick.
	kickSync chan struct{}

	models atomic.Value // []tunnelfb.ModelEntry
}

func newPlane(cfg planeConfig) *plane {
	return &plane{
		cfg:        cfg,
		wg:         sync.WaitGroup{},
		clusterCtx: nil,
		discCancel: nil,
		kickSync:   make(chan struct{}, 1),
		models:     atomic.Value{},
	}
}

// Serve starts the plane's background loops (tracked in wg). Discovery runs on
// a cancelable child context that restartDiscovery swaps on rotation.
func (p *plane) Serve(ctx context.Context) {
	discCtx, cancel := context.WithCancel(ctx)

	p.clusterCtx = ctx
	p.discCancel = cancel

	p.wg.Go(func() { p.discoveryLoop(discCtx) })
	p.wg.Go(func() { p.modelsLoop(ctx) })
	p.wg.Go(func() { p.syncLoop(ctx) })
	p.wg.Go(func() { p.snapshotLoop(ctx) })
}

// restartDiscovery swaps the discovery loop for one announcing the current
// SelfID; used after runtime identity rotation.
func (p *plane) restartDiscovery() {
	if p.clusterCtx == nil {
		return // unit-test environment: loops never started
	}

	p.discCancel() // old loop unwinds on its context

	ctx, cancel := context.WithCancel(p.clusterCtx)

	p.discCancel = cancel

	p.wg.Go(func() {
		p.discoveryLoop(ctx)
	})
}

func (p *plane) discoveryLoop(ctx context.Context) {
	discovery.Serve(ctx, discovery.Config{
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
	ticker := time.NewTicker(modelsInterval)
	defer ticker.Stop()

	p.refreshModels(ctx)

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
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

// syncLoop dials every alive peer on the sync interval; failures are logged
// and retried next tick. A discovery kick runs the same pass immediately, so
// a newly discovered peer becomes routable on first contact.
func (p *plane) syncLoop(ctx context.Context) {
	ticker := time.NewTicker(syncInterval)
	defer ticker.Stop()

	p.syncOnce(ctx)

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			p.syncOnce(ctx)
		case <-p.kickSync:
			p.syncOnce(ctx)
		}
	}
}

func (p *plane) syncOnce(ctx context.Context) {
	peers := p.cfg.table.Alive(time.Now())

	var (
		mu     sync.Mutex
		synced bool
	)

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
				slog.Warn("cluster: sync failed", "peer", peer.ID, "addr", peer.Addr, "error", err)

				return nil // don't abort other peers
			}

			p.cfg.table.ObserveRTT(peer.ID, time.Since(started)) // feeds RTT tie-breaking in the router

			mu.Lock()
			synced = true
			mu.Unlock()

			return nil
		})
	}

	_ = syncGroup.Wait() // all errors are logged and swallowed

	if synced {
		p.saveSnapshot(ctx) // keep the startup cache close to live truth
	}
}

func (p *plane) snapshotLoop(ctx context.Context) {
	ticker := time.NewTicker(snapshotInterval)
	defer ticker.Stop()

	p.saveSnapshot(ctx)

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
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

// mergePeerState (Syncer.OnPeerState) folds replicated settings into the local
// DB last-writer-wins; any change bumps the generation once so the next
// announcement carries the converged view and gossip terminates.
func (p *plane) mergePeerState(peerID, _ string, state tunnelfb.NodeStateInfo) {
	ctx := context.Background()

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
