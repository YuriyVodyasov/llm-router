// Package discovery announces a node on the LAN and discovers peers.
//
// Two transports run in parallel (see docs/architecture.md):
//   - mDNS/DNS-SD service records (_ollama-tunnel._udp);
//   - UDP broadcast fallback for segments where mDNS is unavailable.
//
// Both carry the same lightweight Announcement {node id, QUIC port,
// generation}. Full state exchange happens over QUIC in the membership
// phase — discovery only answers "who exists".
package discovery

import (
	"context"
	"log/slog"
	"sync"
	"time"
)

// Service identity and defaults.
const (
	serviceType        = "_ollama-tunnel._udp"
	serviceDomain      = "local."
	defaultPeriod      = 2 * time.Second
	defaultBroadcastIP = "255.255.255.255"
)

// Announcement is the light "I exist" message: enough to open a QUIC
// connection; the payload of the exchange is state sync's job. Addr is not
// serialized — each transport derives it from its own protocol metadata.
type Announcement struct {
	NodeID string `json:"id"`
	Port   int    `json:"quic_port"`
	Gen    uint64 `json:"gen"` // monotonic generation at announce time
	Addr   string `json:"-"`   // ip of the announcing node
}

// Config configures both discovery transports.
type Config struct {
	NodeID string
	// QUICPort is the egress port peers should dial.
	QUICPort int
	// Gen returns the node's current generation snapshot.
	Gen func() uint64
	// Period between announcements; <= 0 means defaultPeriod.
	Period time.Duration

	// BroadcastPort binds the UDP fallback listener; 0 disables it.
	BroadcastPort int
	// MDNS toggles the mDNS transport; tests may disable it.
	MDNS bool
}

func (c Config) period() time.Duration {
	if c.Period > 0 {
		return c.Period
	}

	return defaultPeriod
}

// Serve runs both transports until ctx is done. onAnnouncement is called from
// transport goroutines — it must be safe for concurrent use and must ignore
// the local node's own ID. Transport-level failures are logged, not fatal.
func Serve(ctx context.Context, cfg Config, onAnnouncement func(Announcement)) {
	announce := func() Announcement {
		return Announcement{NodeID: cfg.NodeID, Port: cfg.QUICPort, Gen: cfg.Gen(), Addr: ""}
	}

	var wg sync.WaitGroup

	wg.Go(func() {
		broadcastLoop(ctx, cfg, announce, onAnnouncement)
	})

	if cfg.MDNS {
		wg.Go(func() {
			mdnsLoop(ctx, cfg, announce, onAnnouncement)
		})
	}

	<-ctx.Done()

	wg.Wait()
}

// broadcastLoop periodically floods announcements over UDP broadcast.
func broadcastLoop(ctx context.Context, cfg Config, announce func() Announcement, onAnnouncement func(Announcement)) {
	if cfg.BroadcastPort == 0 {
		return // broadcast disabled (documented contract)
	}

	listener, err := listenUDP(cfg.BroadcastPort)
	if err != nil {
		slog.Warn("discovery: udp listener disabled", "error", err)

		return
	}

	defer listener.close()

	broadcasterInst, err := newBroadcaster(ctx)
	if err != nil {
		slog.Warn("discovery: udp broadcaster disabled", "error", err)

		return
	}

	defer broadcasterInst.close()

	slog.Info("discovery: broadcasting on udp", "port", cfg.BroadcastPort, "every", cfg.period().String())

	go listener.serve(ctx, cfg.NodeID, onAnnouncement)

	ticker := time.NewTicker(cfg.period())
	defer ticker.Stop()

	broadcasterInst.sendAll(cfg, announce())

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			broadcasterInst.sendAll(cfg, announce())
		}
	}
}

// mdnsLoop registers this node and browses for peers until ctx is done.
func mdnsLoop(
	ctx context.Context,
	cfg Config,
	announce func() Announcement,
	onAnnouncement func(Announcement),
) {
	server := registerMDNS(cfg, announce())
	defer func() {
		if server != nil {
			server.Shutdown()
		}
	}()

	browseMDNS(ctx, cfg.NodeID, onAnnouncement)
}
