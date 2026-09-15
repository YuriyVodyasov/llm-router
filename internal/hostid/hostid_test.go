package hostid

import "testing"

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
