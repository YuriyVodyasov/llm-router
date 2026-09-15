package discovery

import (
	"context"
	"encoding/json"
	"net"
	"reflect"
	"testing"
	"time"

	"github.com/grandcat/zeroconf"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAnnouncementJSONRoundTrip(t *testing.T) {
	a := Announcement{NodeID: "node-1", Port: 4433, Gen: 7}

	data, err := json.Marshal(a)
	require.NoError(t, err)

	var got Announcement
	require.NoError(t, json.Unmarshal(data, &got))

	assert.Equal(t, a.NodeID, got.NodeID)
	assert.Equal(t, a.Port, got.Port)
	assert.Equal(t, a.Gen, got.Gen)
}

func TestBroadcastLoopbackDelivery(t *testing.T) {
	received := make(chan Announcement, 4)

	listener, err := listenUDP(0) // ephemeral port
	require.NoError(t, err)

	defer listener.close()

	localAddr, addrOK := listener.conn.LocalAddr().(*net.UDPAddr)
	require.True(t, addrOK)

	localPort := localAddr.Port

	ctx := t.Context()

	go listener.serve(ctx, "self-node", func(a Announcement) {
		received <- a
	})

	payload := []byte(`{"id":"peer-1","quic_port":4433,"gen":42}`)
	_, sendErr := listener.conn.WriteToUDP(payload, &net.UDPAddr{
		IP:   net.IPv4(127, 0, 0, 1),
		Port: localPort,
	})
	require.NoError(t, sendErr)

	select {
	case got := <-received:
		assert.Equal(t, "peer-1", got.NodeID)
		assert.Equal(t, 4433, got.Port)
		assert.Equal(t, uint64(42), got.Gen)
		assert.Equal(t, "127.0.0.1:4433", got.Addr, "source IP + advertised port")
	case <-time.After(time.Second):
		t.Fatal("announcement was not delivered")
	}
}

func TestListenerFiltersSelfAndGarbage(t *testing.T) {
	received := make(chan Announcement, 4)

	listener, err := listenUDP(0)
	require.NoError(t, err)

	defer listener.close()

	localAddr, addrOK := listener.conn.LocalAddr().(*net.UDPAddr)
	require.True(t, addrOK)

	localPort := localAddr.Port

	ctx := t.Context()

	go listener.serve(ctx, "self-node", func(a Announcement) { received <- a })

	target := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: localPort}

	for _, payload := range []string{
		`{"id":"self-node","quic_port":1,"gen":1}`, // own id
		`not json at all`,                          // foreign garbage
		`{"id":"","quic_port":5,"gen":1}`,          // empty id
		`{"id":"x","quic_port":-3,"gen":1}`,        // bad port
	} {
		_, sendErr := listener.conn.WriteToUDP([]byte(payload), target)
		require.NoError(t, sendErr)
	}

	select {
	case got := <-received:
		t.Fatalf("must not deliver filtered packets, got %+v", got)
	case <-time.After(150 * time.Millisecond):
	}
}

func TestBroadcastOfSubnet(t *testing.T) {
	tests := []struct {
		cidr    string
		wantIP  string
		wantNil bool
	}{
		{cidr: "192.168.1.10/24", wantIP: "192.168.1.255"},
		{cidr: "10.0.5.7/16", wantIP: "10.0.255.255"},
		{cidr: "127.0.0.1/8", wantNil: true}, // loopback excluded
		{cidr: "::1/128", wantNil: true},     // not IPv4
	}

	for _, tt := range tests {
		ip, ipNet, parseErr := net.ParseCIDR(tt.cidr)
		require.NoError(t, parseErr, tt.cidr)

		_ = ip

		got := broadcastOf(ipNet)

		if tt.wantNil {
			assert.Nil(t, got, tt.cidr)

			continue
		}

		require.NotNil(t, got, tt.cidr)
		assert.Equal(t, tt.wantIP, got.String(), tt.cidr)
	}
}

func TestBroadcasterTargetCacheReusedUntilTTL(t *testing.T) {
	b, err := newBroadcaster(t.Context())
	require.NoError(t, err)

	defer b.close()

	first := b.targetsFor(9)
	second := b.targetsFor(9)

	require.NotEmpty(t, first, "targets fall back to the limited broadcast address")

	assert.Equal(t, slicePtr(first), slicePtr(second), "within TTL the cached target slice is reused, not re-walked")

	// Force the cache to expire: the next call must re-resolve.
	b.cached = time.Now().Add(-2 * broadcastCacheTTL)

	refreshed := b.targetsFor(9)
	assert.NotEqual(t, slicePtr(first), slicePtr(refreshed), "after TTL the targets are re-resolved")
}

// slicePtr returns the data pointer of a slice for identity comparison.
func slicePtr(s []*net.UDPAddr) uintptr {
	return reflect.ValueOf(s).Pointer()
}

func TestTXTRecordsAndParse(t *testing.T) {
	a := Announcement{NodeID: "node-9", Gen: 12345}

	parsed, ok := parseTXT(txtRecords(a))
	require.True(t, ok)
	assert.Equal(t, a.NodeID, parsed.NodeID)
	assert.Equal(t, a.Gen, parsed.Gen)
}

func TestParseTXTEdgeCases(t *testing.T) {
	tests := []struct {
		name    string
		records []string
		wantOK  bool
		wantGen uint64
	}{
		{name: "no id", records: []string{"gen=1"}, wantOK: false},
		{name: "bad gen skipped", records: []string{"id=x", "gen=abc"}, wantOK: true, wantGen: 0},
		{name: "no equals", records: []string{"justtext"}, wantOK: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := parseTXT(tt.records)
			assert.Equal(t, tt.wantOK, ok)

			if tt.wantOK {
				assert.Equal(t, tt.wantGen, got.Gen)
			}
		})
	}
}

func TestAnnouncementFromEntry(t *testing.T) {
	entry := zeroconf.NewServiceEntry("ignored-instance", serviceType, serviceDomain)
	entry.Port = 4433
	entry.Text = []string{"id=real-id", "gen=5"}
	entry.AddrIPv4 = []net.IP{net.IPv4(192, 168, 1, 20)}

	a, ok := announcementFromEntry(entry)
	require.True(t, ok)
	assert.Equal(t, "real-id", a.NodeID, "TXT id wins over instance name")
	assert.Equal(t, uint64(5), a.Gen)
	assert.Equal(t, "192.168.1.20:4433", a.Addr, "addr must be dial-ready host:port")
	assert.Equal(t, 4433, a.Port)
}

func TestAnnouncementFromEntryInstanceFallback(t *testing.T) {
	entry := zeroconf.NewServiceEntry("fallback-id", serviceType, serviceDomain)
	entry.Port = 4433
	entry.AddrIPv4 = []net.IP{net.IPv4(10, 1, 2, 3)}

	a, ok := announcementFromEntry(entry)
	require.True(t, ok)
	assert.Equal(t, "fallback-id", a.NodeID)
}

func TestConfigPeriodDefault(t *testing.T) {
	cfg := Config{}
	assert.Equal(t, defaultPeriod, cfg.period())

	cfg.Period = 5 * time.Second
	assert.Equal(t, 5*time.Second, cfg.period())
}

func freeUDPPort(t *testing.T) int {
	t.Helper()

	conn, err := net.ListenUDP("udp", &net.UDPAddr{Port: 0})
	require.NoError(t, err)

	defer conn.Close()

	localAddr, ok := conn.LocalAddr().(*net.UDPAddr)
	require.True(t, ok)

	return localAddr.Port
}

func TestServeRunsUntilContextDone(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 250*time.Millisecond)
	defer cancel()

	broadcastPort := freeUDPPort(t)

	done := make(chan struct{})

	go func() {
		Serve(ctx, Config{
			NodeID:        "test-node",
			QUICPort:      4433,
			Gen:           func() uint64 { return 1 },
			BroadcastPort: broadcastPort,
		}, func(Announcement) {})
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Serve must return after ctx is done")
	}
}
