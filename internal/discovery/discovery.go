// Package discovery announces a node on the LAN and discovers peers via mDNS
// (_ollama-tunnel._udp) and a UDP broadcast fallback, each carrying only a
// lightweight Announcement; discovery answers "who exists", full state sync
// happens over QUIC.
package discovery

import (
	"context"
	"log/slog"
	"sync"
	"time"
)

const (
	serviceType        = "_ollama-tunnel._udp"
	serviceDomain      = "local."
	defaultPeriod      = 2 * time.Second
	defaultBroadcastIP = "255.255.255.255"
)

// Announcement is the "I exist" message: enough to open a QUIC connection.
// Addr is not serialized — each transport derives it from its protocol metadata.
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

// Serve runs both transports until ctx is done. onAnnouncement runs in
// transport goroutines, must be concurrency-safe, and must ignore this node's
// own ID; transport failures are logged, not fatal (a broken LAN path must
// not take the node down), so Serve returns only when ctx is canceled.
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

func broadcastLoop(ctx context.Context, cfg Config, announce func() Announcement, onAnnouncement func(Announcement)) {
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
