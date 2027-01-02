package discovery

import (
	"encoding/json"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestListenUDPBadPort: an out-of-range port must fail fast with an error.
func TestListenUDPBadPort(t *testing.T) {
	_, err := listenUDP(70000)

	require.Error(t, err)
}

// TestBroadcastLoopExitsWhenListenerFails: when the UDP listener cannot be
// opened (port already in use), broadcastLoop must return instead of
// spinning forever — the transport is logged and disabled.
func TestBroadcastLoopExitsWhenListenerFails(t *testing.T) {
	// Occupy a port so listenUDP fails deterministically.
	blocker, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0})
	require.NoError(t, err)

	defer blocker.Close()

	blockerAddr, addrOK := blocker.LocalAddr().(*net.UDPAddr)
	require.True(t, addrOK)

	port := blockerAddr.Port

	ctx := t.Context()

	done := make(chan struct{})

	go func() {
		broadcastLoop(ctx, Config{
			NodeID:        "node-x",
			QUICPort:      4433,
			Gen:           func() uint64 { return 1 },
			BroadcastPort: port,
		}, func() Announcement { return Announcement{NodeID: "node-x", Port: 4433} }, func(Announcement) {})
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("broadcastLoop must return when the UDP listener fails")
	}
}

// TestBroadcasterSendAllDeliversAnnouncement: sendAll marshals the
// announcement and writes it to the resolved targets; the listener on the
// target side receives a well-formed packet.
func TestBroadcasterSendAllDeliversAnnouncement(t *testing.T) {
	listener, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0})
	require.NoError(t, err)

	defer listener.Close()

	b, err := newBroadcaster(t.Context())
	require.NoError(t, err)

	defer b.close()

	// Pin the cache to the unicast target so sendAll never broadcasts on the
	// real segment; the payload must still arrive.
	listenerAddr, addrOK := listener.LocalAddr().(*net.UDPAddr)
	require.True(t, addrOK)

	b.targets = []*net.UDPAddr{listenerAddr}
	b.cached = time.Now()

	b.sendAll(Config{BroadcastPort: 9}, Announcement{NodeID: "node-x", Port: 4433, Gen: 7})

	require.NoError(t, listener.SetReadDeadline(time.Now().Add(2*time.Second)))

	buf := make([]byte, udpReadBufferSize)

	n, _, err := listener.ReadFromUDP(buf)
	require.NoError(t, err)

	var got Announcement

	require.NoError(t, json.Unmarshal(buf[:n], &got))
	assert.Equal(t, "node-x", got.NodeID)
	assert.Equal(t, 4433, got.Port)
	assert.Equal(t, uint64(7), got.Gen)
}

// TestBroadcastAddrsExcludesLoopback: the IPv4 broadcast addresses of up
// interfaces with broadcast flag are returned; loopback never appears.
func TestBroadcastAddrsExcludesLoopback(t *testing.T) {
	addrs := broadcastAddrs(4433)

	for _, addr := range addrs {
		assert.NotContains(t, addr, "127.0.0.1", "loopback must never be a broadcast target")
	}
}
