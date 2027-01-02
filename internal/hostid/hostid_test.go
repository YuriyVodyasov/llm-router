package hostid

import (
	"crypto/sha256"
	"encoding/hex"
	"net"
	"slices"
	"sync"
	"testing"
)

// sha256Hex derives the fingerprint the same way Fingerprint does, so the
// expected value is computed from the synthetic id, not hardcoded.
func sha256Hex(raw string) string {
	sum := sha256.Sum256([]byte(raw))

	return hex.EncodeToString(sum[:])
}

func TestPickPreferred(t *testing.T) {
	tests := []struct {
		name string
		set  []string
		want string
	}{
		{
			name: "ipv4 global wins over other families",
			set:  []string{"127.0.0.1", "169.254.1.1", "10.0.0.9", "fd20::1"},
			want: "10.0.0.9",
		},
		{
			name: "loopback and link-local excluded, ipv6 fallback",
			set:  []string{"127.0.0.1", "::1", "169.254.1.1", "fe80::1", "2001:db8::5"},
			want: "2001:db8::5",
		},
		{
			name: "loopback-only yields empty",
			set:  []string{"127.0.0.1", "::1"},
			want: "",
		},
		{
			name: "empty set yields empty",
			set:  nil,
			want: "",
		},
		{
			name: "unparseable entries are skipped",
			set:  []string{"not-an-ip", "10.0.0.7"},
			want: "10.0.0.7",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := pickPreferred(toSet(tt.set)); got != tt.want {
				t.Fatalf("pickPreferred(%v) = %q, want %q", tt.set, got, tt.want)
			}
		})
	}
}

func toSet(ips []string) map[string]struct{} {
	set := make(map[string]struct{}, len(ips))

	for _, ip := range ips {
		set[ip] = struct{}{}
	}

	return set
}

func resetFingerprintCache() {
	fingerprintOnce = sync.Once{}
	cachedFingerprint = ""
}

// TestFingerprintSynthetic verifies the SHA-256 fingerprint derivation from an
// injected machine id (empty id fails open with an empty fingerprint).
func TestFingerprintSynthetic(t *testing.T) {
	original := readMachineID
	defer func() { readMachineID = original }()

	tests := []struct {
		name string
		raw  string
		want string
	}{
		{name: "empty id fails open", raw: "", want: ""},
		{name: "synthetic id", raw: "synthetic-machine-id", want: sha256Hex("synthetic-machine-id")},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			resetFingerprintCache()
			readMachineID = func() string { return tt.raw }

			if got := Fingerprint(); got != tt.want {
				t.Fatalf("Fingerprint() = %q, want %q", got, tt.want)
			}
		})
	}
}

// TestIsLocalIPLoopbackAndForeign verifies the hermetic paths of IsLocalIP:
// loopback short-circuits (with and without a port), foreign IPs never match.
func TestIsLocalIPLoopbackAndForeign(t *testing.T) {
	tests := []struct {
		name string
		addr string
		want bool
	}{
		{name: "bare loopback", addr: "127.0.0.1", want: true},
		{name: "loopback with port", addr: "127.0.0.1:8080", want: true},
		{name: "ipv6 loopback with port", addr: "[::1]:4433", want: true},
		{name: "bare foreign ip", addr: "203.0.113.7", want: false},
		{name: "foreign ip with port", addr: "203.0.113.7:4433", want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := IsLocalIP(tt.addr); got != tt.want {
				t.Fatalf("IsLocalIP(%q) = %v, want %v", tt.addr, got, tt.want)
			}
		})
	}
}

// TestCollectLocalIPsContainsLoopback asserts the real interface walk sees the
// loopback address (every host has one).
func TestCollectLocalIPsContainsLoopback(t *testing.T) {
	set := collectLocalIPs()
	if set == nil {
		t.Fatal("collectLocalIPs returned nil")
	}
	if _, ok := set["127.0.0.1"]; !ok {
		t.Fatal("collectLocalIPs must contain the loopback address")
	}
}

// TestPreferredLocalIPMatchesPurePick verifies the cached getter agrees with
// the pure selection over the real local-IP set (same machine state).
func TestPreferredLocalIPMatchesPurePick(t *testing.T) {
	got := PreferredLocalIP()
	want := pickPreferred(collectLocalIPs())
	if got != want {
		t.Fatalf("PreferredLocalIP() = %q, want %q", got, want)
	}
}

// TestSortIPsOrdersBy16ByteForm verifies the stable ordering of mixed
// families and addresses.
func TestSortIPsOrdersBy16ByteForm(t *testing.T) {
	ips := []net.IP{
		net.ParseIP("10.0.0.2"),
		net.ParseIP("192.168.1.1"),
		net.ParseIP("10.0.0.1"),
		net.ParseIP("::1"),
		net.ParseIP("2001:db8::1"),
	}

	sorted := sortIPs(ips)
	got := make([]string, 0, len(sorted))
	for _, ip := range sorted {
		got = append(got, ip.String())
	}

	want := []string{"::1", "10.0.0.1", "10.0.0.2", "192.168.1.1", "2001:db8::1"}
	if !slices.Equal(got, want) {
		t.Fatalf("sortIPs = %v, want %v", got, want)
	}
}
