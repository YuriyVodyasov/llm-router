package discovery

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strconv"
	"syscall"
	"time"
)

const (
	udpReadBufferSize = 1500 // plenty for the tiny JSON announcement
	dialTimeout       = time.Second

	// broadcastCacheTTL caps how long resolved broadcast targets stay cached (interfaces rarely change).
	broadcastCacheTTL = 30 * time.Second
)

var errNotUDPConn = errors.New("udp dial: not a UDPConn")

type udpListener struct {
	conn *net.UDPConn
}

func listenUDP(port int) (*udpListener, error) {
	conn, err := net.ListenUDP("udp", &net.UDPAddr{Port: port})
	if err != nil {
		return nil, fmt.Errorf("listen udp :%d: %w", port, err)
	}

	return &udpListener{conn: conn}, nil
}

func (l *udpListener) close() {
	err := l.conn.Close()
	if err != nil {
		slog.Warn("discovery: close udp listener", "error", err)
	}
}

func (l *udpListener) serve(ctx context.Context, selfID string, onAnnouncement func(Announcement)) {
	buf := make([]byte, udpReadBufferSize)

	for {
		n, src, err := l.conn.ReadFromUDP(buf)
		if err != nil {
			if ctx.Err() != nil {
				return
			}

			slog.Warn("discovery: udp read", "error", err)

			continue
		}

		var incoming Announcement

		parseErr := json.Unmarshal(buf[:n], &incoming)
		if parseErr != nil || incoming.NodeID == "" || incoming.Port <= 0 || incoming.NodeID == selfID {
			continue
		}

		if src.IP != nil && src.IP.To4() != nil {
			incoming.Addr = net.JoinHostPort(src.IP.String(), strconv.Itoa(incoming.Port))
		}

		onAnnouncement(incoming)
	}
}

type broadcaster struct {
	conn    *net.UDPConn
	targets []*net.UDPAddr
	cached  time.Time
}

func newBroadcaster(ctx context.Context) (*broadcaster, error) {
	listenCfg := net.ListenConfig{}
	listenCfg.Control = func(_, _ string, rawConn syscall.RawConn) error {
		return setBroadcast(rawConn)
	}

	packetConn, err := listenCfg.ListenPacket(ctx, "udp", ":0")
	if err != nil {
		return nil, fmt.Errorf("udp dial: %w", err)
	}

	conn, ok := packetConn.(*net.UDPConn)
	if !ok {
		_ = packetConn.Close()

		return nil, errNotUDPConn
	}

	return &broadcaster{conn: conn, targets: nil, cached: time.Time{}}, nil
}

func (b *broadcaster) close() {
	_ = b.conn.Close()
}

func (b *broadcaster) sendAll(cfg Config, announcement Announcement) {
	payload, err := json.Marshal(announcement)
	if err != nil {
		slog.Warn("discovery: marshal announcement", "error", err)

		return
	}

	for _, raddr := range b.targetsFor(cfg.BroadcastPort) {
		_, writeErr := b.conn.WriteToUDP(payload, raddr)
		if writeErr != nil {
			slog.Warn("discovery: udp write", "target", raddr, "error", writeErr)
		}
	}
}

func (b *broadcaster) targetsFor(port int) []*net.UDPAddr {
	if b.targets != nil && time.Since(b.cached) < broadcastCacheTTL {
		return b.targets
	}

	addrs := broadcastAddrs(port)
	if len(addrs) == 0 {
		addrs = []string{net.JoinHostPort(defaultBroadcastIP, strconv.Itoa(port))}
	}

	targets := make([]*net.UDPAddr, 0, len(addrs))

	for _, target := range addrs {
		raddr, addrErr := net.ResolveUDPAddr("udp", target)
		if addrErr != nil {
			continue
		}

		targets = append(targets, raddr)
	}

	b.targets = targets
	b.cached = time.Now()

	return targets
}

func broadcastAddrs(port int) []string {
	interfaces, err := net.Interfaces()
	if err != nil {
		slog.Warn("discovery: list interfaces", "error", err)

		return nil
	}

	addrs := make([]string, 0, len(interfaces))

	for _, iface := range interfaces {
		if iface.Flags&net.FlagUp == 0 || iface.Flags&net.FlagBroadcast == 0 {
			continue
		}

		ifaceAddrs, ifaceErr := iface.Addrs()
		if ifaceErr != nil {
			continue
		}

		for _, ifaceAddr := range ifaceAddrs {
			ipNet, ok := ifaceAddr.(*net.IPNet)
			if !ok {
				continue
			}

			broadcast := broadcastOf(ipNet)
			if broadcast == nil {
				continue
			}

			addrs = append(addrs, net.JoinHostPort(broadcast.String(), strconv.Itoa(port)))
		}
	}

	return addrs
}

func broadcastOf(ipNet *net.IPNet) net.IP {
	ip := ipNet.IP.To4()
	if ip == nil || len(ipNet.Mask) != 4 {
		return nil
	}

	out := make(net.IP, len(ip))
	for i := range ip {
		out[i] = ip[i] | ^ipNet.Mask[i]
	}

	if out.IsLoopback() {
		return nil
	}

	return out
}
