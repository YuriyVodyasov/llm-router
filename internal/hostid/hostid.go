// Package hostid provides a stable host fingerprint (for detecting cloned
// nodes at boot) and the set of local IPs (for telling self-echoes from
// identity twins).
package hostid

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"net"
	"slices"
	"sync"
)

// readMachineID is injectable so tests can feed synthetic ids.
//
//nolint:gochecknoglobals // injection seam for tests
var readMachineID = platformMachineID

//nolint:gochecknoglobals // sync.Once cache for fingerprint
var fingerprintOnce sync.Once

//nolint:gochecknoglobals // cache for the sync.Once above
var cachedFingerprint string

// Fingerprint is a hex SHA-256 of the platform machine id: stable across
// reboots, empty when the platform exposes nothing (callers must fail open).
func Fingerprint() string {
	fingerprintOnce.Do(func() {
		raw := readMachineID()
		if raw == "" {
			return
		}

		sum := sha256.Sum256([]byte(raw))
		cachedFingerprint = hex.EncodeToString(sum[:])
	})

	return cachedFingerprint
}

var (
	//nolint:gochecknoglobals // sync.Once cache for local IPs
	localIPsOnce sync.Once

	//nolint:gochecknoglobals // cache for the sync.Once above
	localIPs map[string]struct{}
)

//nolint:gochecknoglobals // sync.Once cache for the preferred local IP
var preferredIPOnce sync.Once

//nolint:gochecknoglobals // cache for the preferred local IP
var cachedPreferredIP string

// PreferredLocalIP is the node's advertised local IP: first global IPv4, else
// IPv6, else "" (loopback-only hosts, cached).
func PreferredLocalIP() string {
	preferredIPOnce.Do(func() {
		localIPsOnce.Do(func() { localIPs = collectLocalIPs() })

		cachedPreferredIP = pickPreferred(localIPs)
	})

	return cachedPreferredIP
}

func pickPreferred(set map[string]struct{}) string {
	var (
		v4s []net.IP
		v6s []net.IP
	)

	for ip := range set {
		parsed := net.ParseIP(ip)
		if parsed == nil || !isGlobal(parsed) {
			continue
		}

		if parsed.To4() != nil {
			v4s = append(v4s, parsed)
		} else {
			v6s = append(v6s, parsed)
		}
	}

	v4s = sortIPs(v4s)
	v6s = sortIPs(v6s)

	if len(v4s) > 0 {
		return v4s[0].String()
	}

	if len(v6s) > 0 {
		return v6s[0].String()
	}

	return ""
}

func isGlobal(ip net.IP) bool {
	return !ip.IsLoopback() && !ip.IsLinkLocalUnicast() &&
		!ip.IsMulticast() && !ip.IsUnspecified()
}

// sortIPs orders IPs by 16-byte form so the pick is stable across runs.
func sortIPs(ips []net.IP) []net.IP {
	slices.SortFunc(ips, func(a, b net.IP) int {
		return bytes.Compare(a.To16(), b.To16())
	})

	return ips
}

// IsLocalIP reports whether addr ("host:port" or bare IP) belongs to this
// machine; unparseable inputs count as non-local.
func IsLocalIP(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		host = addr
	}

	if ip := net.ParseIP(host); ip != nil && ip.IsLoopback() {
		return true
	}

	localIPsOnce.Do(func() { localIPs = collectLocalIPs() })

	_, ok := localIPs[host]

	return ok
}

func collectLocalIPs() map[string]struct{} {
	set := make(map[string]struct{})

	ifaces, err := net.Interfaces()
	if err != nil {
		return set
	}

	for _, iface := range ifaces {
		addrs, addrErr := iface.Addrs()
		if addrErr != nil {
			continue
		}

		for _, addr := range addrs {
			if ipnet, ok := addr.(*net.IPNet); ok {
				set[ipnet.IP.String()] = struct{}{}
			}
		}
	}

	return set
}
