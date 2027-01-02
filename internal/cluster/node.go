// Package cluster owns the node's control plane: identity, peer table,
// discovery, state sync, resource telemetry and runtime twin recovery. The
// Node aggregate wires the plane/rotation/telemetry sub-components and exposes
// the narrow seams the composition root feeds to the ingress router, the
// egress control stream and the console.
package cluster

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/quic-go/quic-go"

	"github.com/YuriyVodyasov/llm-router/internal/hostid"
	"github.com/YuriyVodyasov/llm-router/internal/management"
	"github.com/YuriyVodyasov/llm-router/internal/membership"
	"github.com/YuriyVodyasov/llm-router/internal/mtls"
	"github.com/YuriyVodyasov/llm-router/internal/occupied"
	"github.com/YuriyVodyasov/llm-router/internal/quicx"
	"github.com/YuriyVodyasov/llm-router/internal/router"
	"github.com/YuriyVodyasov/llm-router/internal/store"
	"github.com/YuriyVodyasov/llm-router/internal/tunnelfb"
	"github.com/YuriyVodyasov/llm-router/pkg/version"
)

// Config bundles everything the control plane needs besides flags already parsed in main.
type Config struct {
	DBPath        string
	QUICPort      int
	BroadcastPort int

	// OllamaURL is the local Ollama base URL for registry polls.
	OllamaURL string

	// UserMachine tags this node as a user machine (vs a server role) in the NodeState it announces.
	UserMachine bool

	ClientCert string
	ClientKey  string
	CA         string

	// ConnCache is the shared per-peer QUIC connection cache; the ingress
	// data plane uses the same one. nil loads the client mTLS from the cert
	// flags and builds a private cache (multiplies handshakes per pair).
	ConnCache *quicx.ConnCache

	// EnableQlog enables qlog tracing on control-plane dials (only used when ConnCache is nil).
	EnableQlog bool

	// LocalIP supplies the node's advertised local IP for the console self row; nil defaults to hostid.PreferredLocalIP.
	LocalIP func() string

	// GatewayModels is the list of Ollama model names this node serves through
	// a gateway node (OpenAI-compatible upstream); unioned into the advertised registry.
	GatewayModels []string
}

// Node owns the node's control plane: identity, peer table, discovery, state
// sync and snapshot persistence, plus the sub-components that run the loops,
// twin recovery and resource telemetry. Zero values until Start succeeds.
type Node struct {
	// Manager embeds the cluster settings API; wired in Start after the state
	// it applies to exists. Its promoted methods are the console's mutation path.
	*management.Manager

	db     *store.Store
	table  *membership.Table
	syncer *membership.Syncer

	// peers is the shared per-peer QUIC connection cache: the syncer's control streams and the ingress data plane draw
	// from the same pool.
	peers *quicx.ConnCache

	gen atomic.Uint64

	// selfID holds the current node id; runtime twin recovery may rotate it, so readers go through SelfID().
	selfID atomic.Value // string

	hostname    string
	nodeVer     string
	userMachine bool

	ollamaURL string

	// occupied decides whether the node is user-occupied and dropped from routing.
	occupied *occupied.Detector

	// shared reflects whether the node opts in to inbound cluster routing (share toggle); false drops it from peers'
	// candidate collection.
	shared atomic.Bool

	// routingTable holds the cluster-wide model routing table (from the model_routing setting); nil when no rules are
	// configured.
	routingTable atomic.Pointer[router.RoutingTable]

	// selfAddr is this node's advertised QUIC address (host:port), computed once in Start; the address does not change in
	// process life.
	selfAddr string

	// gatewayModels is the gateway-served model registry, unioned into the advertised model list.
	gatewayModels []string

	// Sub-components, each owning its own state and loops.
	plane     *plane
	rotation  *rotation
	telemetry *telemetry

	// events is the async routing-history writer; its worker flushes route decisions to the store off the request hot
	// path.
	events *eventLog

	// settingsMu guards settingsGen/settingsValid/settingsEntries: the
	// announcement settings snapshot is cached against Store.SettingsGen so
	// gossip doesn't re-read a converged table on every sync exchange.
	settingsMu      sync.Mutex
	settingsGen     uint64
	settingsValid   bool
	settingsEntries []tunnelfb.SettingEntry
}

// SelfID returns the current node id (rotation-aware).
func (n *Node) SelfID() string {
	id, _ := n.selfID.Load().(string)

	return id
}

// Start opens the state DB, restores identity and the peer snapshot, builds
// the syncer, the settings manager and the three sub-components, then
// restores the persisted settings. It does not start any loops — call ServeLoops.
//
//nolint:funlen // orchestrates DB, identity, peers, syncer and sub-components
func Start(ctx context.Context, cfg Config) (*Node, error) {
	stateDB, err := store.Open(ctx, cfg.DBPath)
	if err != nil {
		return nil, fmt.Errorf("open state db: %w", err)
	}

	hostname := loadHostname()

	ident, err := stateDB.GetOrCreateIdentity(ctx, hostname, hostid.Fingerprint())
	if err != nil {
		_ = stateDB.Close(ctx)

		return nil, fmt.Errorf("load identity: %w", err)
	}

	snaps, err := stateDB.LoadPeers(ctx)
	if err != nil {
		_ = stateDB.Close(ctx)

		return nil, fmt.Errorf("load peer snapshot: %w", err)
	}

	table := membership.New(membership.Config{
		SelfID:      ident.ID,
		PeerTimeout: 0, // default
	})
	table.RestoreFromSnapshots(snaps)

	detector := occupied.New(occupied.Config{}) //nolint:exhaustruct_v5 // all-default config

	localIP := cfg.LocalIP
	if localIP == nil {
		localIP = hostid.PreferredLocalIP
	}

	selfAddr := joinSelfAddr(localIP(), cfg.QUICPort)

	node := &Node{
		db:              stateDB,
		table:           table,
		peers:           nil, // wired below, after the shared cache is resolved
		syncer:          nil, // built below with a state source bound to node
		gen:             atomic.Uint64{},
		selfID:          atomic.Value{},
		hostname:        hostname,
		nodeVer:         version.New().Ver,
		userMachine:     cfg.UserMachine,
		ollamaURL:       cfg.OllamaURL,
		occupied:        detector,
		shared:          atomic.Bool{},
		routingTable:    atomic.Pointer[router.RoutingTable]{},
		selfAddr:        selfAddr,
		gatewayModels:   cfg.GatewayModels,
		Manager:         nil, // wired below with closures over node
		plane:           nil,
		rotation:        nil,
		telemetry:       nil,
		events:          nil, // built below in Start
		settingsMu:      sync.Mutex{},
		settingsGen:     0,
		settingsValid:   false, // first announce builds the cache eagerly
		settingsEntries: nil,
	}
	node.selfID.Store(ident.ID)
	node.gen.Store(1)       // bumped whenever local state changes (load updates come later phases)
	node.shared.Store(true) // shared by default; share toggle opts out

	conns := cfg.ConnCache
	if conns == nil {
		clientTLS, err := mtls.LoadMTLSConfig("client", cfg.ClientCert, cfg.ClientKey, cfg.CA, "egress")
		if err != nil {
			_ = stateDB.Close(ctx)

			return nil, fmt.Errorf("load sync client mTLS: %w", err)
		}

		conns = quicx.NewConnCache(clientTLS, cfg.EnableQlog)
	}

	node.peers = conns

	node.syncer = membership.NewSyncer(table, node.peers, node.CurrentState)

	// The cluster settings API applies to runtime state through narrow hooks;
	// Start owns their wiring so the manager itself stays field-free.
	node.Manager = management.New(management.Config{
		Store:  stateDB,
		SelfID: node.SelfID,
		ApplyOccupied: func(isOccupied bool) {
			if isOccupied {
				yes := true

				node.occupied.SetManual(&yes)

				return
			}

			node.occupied.SetManual(nil)
		},
		ApplyShare: func(shared bool) {
			node.shared.Store(shared)
		},
		ApplyRouting: func(rules []router.RoutingRule) {
			node.routingTable.Store(router.NewRoutingTable(rules))
		},
		RoutingRules: func() []router.RoutingRule {
			table := node.routingTable.Load()
			if table == nil {
				return nil
			}

			return table.Rules()
		},
		Bump: func() {
			node.gen.Add(1)
		},
	})
	node.Restore(ctx)

	// Sub-components: the control-plane loops (plane), resources/telemetry
	// (telemetry) and twin recovery (rotation) each take the narrow seams they need.
	node.plane = newPlane(planeConfig{
		table:         table,
		syncer:        node.syncer,
		db:            stateDB,
		selfID:        node.SelfID,
		gen:           node.gen.Load,
		bump:          func() { node.gen.Add(1) },
		ollamaURL:     cfg.OllamaURL,
		quicPort:      cfg.QUICPort,
		broadcastPort: cfg.BroadcastPort,
	})
	node.telemetry = newTelemetry(detector, func() { node.gen.Add(1) }, node.gen.Load, cfg.OllamaURL)
	node.events = newEventLog(stateDB)
	node.rotation = newRotation(rotationConfig{
		db:               stateDB,
		hostname:         hostname,
		fingerprint:      hostid.Fingerprint(),
		applyRotated:     node.applyRotatedID,
		restartDiscovery: node.plane.restartDiscovery,
	})

	// Wire sync callbacks after the sub-components exist: twin detection
	// (any exchange partner claiming our id triggers rotation) and the LWW
	// settings merge on every peer-state exchange.
	node.syncer.OnSelfCollision = node.rotation.onSelfCollision
	node.syncer.OnPeerState = node.plane.mergePeerState

	slog.Info("cluster: node started", "id", ident.ID, "hostname", hostname, "restored_peers", len(snaps))

	return node, nil
}

// Stop drains the routing-history writer and then closes the state store; it must run last in the shutdown sequence.
func (n *Node) Stop(ctx context.Context) error {
	if n.events != nil {
		n.events.drain()
	}

	err := n.db.Close(ctx)
	if err != nil {
		return fmt.Errorf("close store: %w", err)
	}

	return nil
}

// ServeLoops starts the sub-component loops (discovery, state sync, snapshot,
// models and resource telemetry). This function returns immediately.
func (n *Node) ServeLoops(ctx context.Context) {
	n.plane.Serve(ctx)
	n.telemetry.Serve(ctx)
	n.events.run()
}

// WaitLoops blocks until every background loop has returned (shutdown path:
// cancel the loops' context first). It honors ctx: if the loops do not drain
// within the budget, the wait returns so ordered shutdown can keep progressing.
// Loops that survive are abandoned at process exit.
func (n *Node) WaitLoops(ctx context.Context) {
	// Mark the plane shutting down before waiting: a rotation racing shutdown
	// must not relaunch discovery after the WaitGroup is being waited on.
	n.plane.stop()

	done := make(chan struct{})

	go func() {
		n.plane.wg.Wait()
		n.telemetry.wg.Wait()

		close(done)
	}()

	select {
	case <-done:
	case <-ctx.Done():
		slog.Warn("cluster: loops did not drain within budget, abandoning them")
	}
}

// CloseAll closes the shared cached peer connections (control + data); it must follow WaitLoops in the shutdown
// sequence.
func (n *Node) CloseAll() {
	n.syncer.CloseAll()
}

// Peers exposes the shared per-peer QUIC connection cache so the ingress config can bind the data plane to the same
// pool the syncer uses.
func (n *Node) Peers() *quicx.ConnCache {
	return n.peers
}

// AlivePeers is the router-facing view of live cluster peers. It is the public seam the ingress-router config binds to
// instead of the raw table.
func (n *Node) AlivePeers() []membership.Peer {
	return n.table.Alive(time.Now())
}

// ObservePeerLoad records a peer's load observation for routing decisions and RTT tie-breaking. Public seam, no
// internal table exposure.
func (n *Node) ObservePeerLoad(peerID string, percent uint8, inflight, queue uint32) {
	n.table.ObserveLoad(peerID, percent, inflight, queue, time.Now())
}

// RoutingTable returns the cluster-wide model routing table, or nil when no rules are configured. Router-facing seam,
// mirrors the model_routing setting.
func (n *Node) RoutingTable() *router.RoutingTable {
	return n.routingTable.Load()
}

// RecordEvent hands a routing decision to the async writer. It never blocks
// the request path: a saturated queue drops the event (counted, not fatal) —
// the routing history is a diagnostic, not a correctness path. Public seam.
func (n *Node) RecordEvent(e store.RouteEvent) {
	n.events.record(e)
}

// HandleIncoming adapts the node to egress.Config.Control.
func (n *Node) HandleIncoming(
	ctx context.Context,
	stream *quic.Stream,
	senderID, senderAddr string,
	state *tunnelfb.NodeStateInfo,
) {
	n.syncer.HandleIncoming(ctx, stream, senderID, senderAddr, state)
}

// AttachTunnelLoad wires the running egress role into announcements; called once right after the QUIC listener binds.
func (n *Node) AttachTunnelLoad(src LoadSource) {
	n.telemetry.attachLoad(src)
}

// DB exposes the state store to sibling features (the console's settings and event views) without leaking the rest of
// the runtime.
func (n *Node) DB() *store.Store {
	return n.db
}

// Table exposes the peer table to sibling features (the console's peer view).
func (n *Node) Table() *membership.Table {
	return n.table
}

// OccupiedStatus exposes the detector status to the console.
func (n *Node) OccupiedStatus() occupied.Status {
	return n.occupied.Status()
}

// Shared exposes the share opt-out to the console.
func (n *Node) Shared() bool {
	return n.shared.Load()
}

// SelfAddr is this node's own advertised QUIC address (host:port) for the
// console self row. It returns "" when no global local IP is resolvable. The
// address is computed once in Start and cached, so the render path never touches the network.
func (n *Node) SelfAddr() string {
	return n.selfAddr
}

// joinSelfAddr pairs a host with a QUIC port for the console self row; returns "" for an empty host.
func joinSelfAddr(host string, port int) string {
	if host == "" {
		return ""
	}

	return net.JoinHostPort(host, strconv.Itoa(port))
}

// SelfModels returns the local model registry snapshot, unioned with any gateway-served model names so a gateway node
// advertises what it can route.
func (n *Node) SelfModels() []tunnelfb.ModelEntry {
	local := n.plane.modelsSnapshot()

	if len(n.gatewayModels) == 0 {
		return local
	}

	localNames := make(map[string]struct{}, len(local))

	for _, m := range local {
		localNames[m.Name] = struct{}{}
	}

	out := make([]tunnelfb.ModelEntry, 0, len(local)+len(n.gatewayModels))
	out = append(out, local...)

	for _, name := range n.gatewayModels {
		if _, seen := localNames[name]; !seen {
			out = append(out, tunnelfb.ModelEntry{Name: name, Size: 0})
		}
	}

	return out
}

// CurrentState is a membership.StateSource: our announcement-ready snapshot.
func (n *Node) CurrentState() tunnelfb.NodeStateInfo {
	snap := n.telemetry.snapshot()

	inflight, queue := n.telemetry.loadSnapshot()

	return tunnelfb.NodeStateInfo{
		ID:             n.SelfID(),
		Generation:     n.gen.Load(),
		Hostname:       n.hostname,
		Version:        n.nodeVer,
		Models:         n.SelfModels(),
		Settings:       n.selfSettings(),
		GPU:            snap.gpu.Name,
		GPUCount:       uint32(snap.gpu.Count), //nolint:gosec // bounded by physical hardware
		VRAMTotalMB:    snap.gpu.VRAMTotalMB,
		CPUCores:       snap.sys.CPUCores,
		RAMMB:          snap.sys.RAMTotalMB,
		RAMUsedMB:      snap.sys.RAMUsedMB,
		SwapTotalMB:    snap.sys.SwapTotalMB,
		SwapUsedMB:     snap.sys.SwapUsedMB,
		Load1:          snap.sys.Load1,
		IsUserMachine:  n.userMachine,
		UserOccupied:   n.occupied.Occupied(),
		Shared:         n.shared.Load(),
		Inflight:       inflight,
		Queue:          queue,
		LoadPercent:    snap.sys.LoadPercent(),
		GPUUtilPercent: snap.gpu.MaxUtilPct,
		VRAMUsedMB:     snap.gpu.VRAMUsedMB,
	}
}

// selfSettings snapshots the local (already converged) settings table for
// announcement; failures degrade to an empty list rather than dropping sync.
// The snapshot is cached against Store.SettingsGen so each gossip tick hits
// the cache instead of a full table read + FlatBuffers build.
func (n *Node) selfSettings() []tunnelfb.SettingEntry {
	n.settingsMu.Lock()

	gen := n.db.SettingsGen()
	if n.settingsValid && n.settingsGen == gen {
		out := n.settingsEntries
		n.settingsMu.Unlock()

		return out
	}
	n.settingsMu.Unlock()

	// Slow path: the DB read can block on I/O, so it happens outside the lock; a concurrent refresh is harmless.
	list, err := n.db.Settings(context.Background())
	if err != nil {
		slog.Warn("cluster: list settings for announcement", "error", err)

		return nil
	}

	out := make([]tunnelfb.SettingEntry, 0, len(list))

	for _, setting := range list {
		out = append(out, tunnelfb.SettingEntry{
			Key:       setting.Key,
			Value:     setting.Value,
			Version:   setting.Version,
			UpdatedAt: setting.UpdatedAt.UnixNano(),
			Writer:    setting.Writer,
		})
	}

	n.settingsMu.Lock()
	defer n.settingsMu.Unlock()

	// Another goroutine may have refreshed the cache while we read; prefer its snapshot when it covers this generation.
	if n.settingsValid && n.settingsGen >= gen {
		return n.settingsEntries
	}

	n.settingsGen = gen
	n.settingsValid = true
	n.settingsEntries = out

	return out
}

// applyRotatedID installs a freshly rotated identity on the runtime state; it is the rotation component's seam into
// Node.
func (n *Node) applyRotatedID(newID string) {
	n.selfID.Store(newID)
	n.table.SetSelfID(newID)
	n.gen.Add(1)
}

// osHostname is the production hostname source; tests substitute a fake.
//
//nolint:gochecknoglobals // injection seam for regression tests
var osHostname = os.Hostname

// loadHostname returns the machine hostname, or "unknown" when it cannot be read.
func loadHostname() string {
	hostname, err := osHostname()
	if err != nil || hostname == "" {
		return "unknown"
	}

	return hostname
}
