package discovery

import (
	"context"
	"log/slog"
	"net"
	"strconv"

	"github.com/grandcat/zeroconf"
)

const (
	txtKeyID  = "id"
	txtKeyGen = "gen"
)

// registerMDNS publishes _ollama-tunnel._udp.<local>; node id goes in TXT
// records because resolvers may rewrite conflicting instance names but never TXT.
func registerMDNS(cfg Config, a Announcement) *zeroconf.Server {
	server, err := zeroconf.Register(cfg.NodeID, serviceType, serviceDomain, cfg.QUICPort, txtRecords(a), nil)
	if err != nil {
		slog.Warn("discovery: mdns register", "error", err)

		return nil
	}

	return server
}

func browseMDNS(ctx context.Context, selfID string, onAnnouncement func(Announcement)) {
	resolver, resolverErr := zeroconf.NewResolver(nil)
	if resolverErr != nil {
		slog.Warn("discovery: mdns resolver", "error", resolverErr)

		return
	}

	entries := make(chan *zeroconf.ServiceEntry, 16) //nolint:mnd // small decoupling buffer

	browseErr := resolver.Browse(ctx, serviceType, serviceDomain, entries)
	if browseErr != nil {
		slog.Warn("discovery: mdns browse", "error", browseErr)

		return
	}

	for entry := range entries {
		a, ok := announcementFromEntry(entry)
		if !ok || a.NodeID == selfID {
			continue
		}

		onAnnouncement(a)
	}
}

func announcementFromEntry(entry *zeroconf.ServiceEntry) (Announcement, bool) {
	var zero Announcement

	if entry == nil || entry.Port <= 0 {
		return zero, false
	}

	announce := zero
	if fromTXT, ok := parseTXT(entry.Text); ok {
		announce = fromTXT
	} else {
		announce.NodeID = entry.Instance
	}

	switch {
	case len(entry.AddrIPv4) > 0:
		announce.Addr = net.JoinHostPort(entry.AddrIPv4[0].String(), strconv.Itoa(entry.Port))
	case len(entry.AddrIPv6) > 0:
		announce.Addr = net.JoinHostPort(entry.AddrIPv6[0].String(), strconv.Itoa(entry.Port))
	default:
		return zero, false
	}

	announce.Port = entry.Port

	if announce.NodeID == "" {
		return zero, false
	}

	return announce, true
}

func txtRecords(a Announcement) []string {
	return []string{
		txtKeyID + "=" + a.NodeID,
		txtKeyGen + "=" + strconv.FormatUint(a.Gen, 10),
	}
}

func parseTXT(records []string) (Announcement, bool) {
	var zero Announcement

	var announce Announcement

	for _, record := range records {
		key, value, found := cutRecord(record)
		if !found {
			continue
		}

		switch key {
		case txtKeyID:
			announce.NodeID = value
		case txtKeyGen:
			gen, genErr := strconv.ParseUint(value, 10, 64)
			if genErr != nil {
				continue
			}

			announce.Gen = gen
		}
	}

	if announce.NodeID == "" {
		return zero, false
	}

	return announce, true
}

func cutRecord(record string) (string, string, bool) {
	for i := range len(record) {
		if record[i] != '=' {
			continue
		}

		return record[:i], record[i+1:], true
	}

	return "", "", false
}
