package quicx

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestQuicConfigDefaults(t *testing.T) {
	cfg := QuicConfig(false, true)

	require.NotNil(t, cfg)
	assert.Equal(t, defaultIdleTimeout, cfg.MaxIdleTimeout)
	assert.Equal(t, defaultKeepAlivePeriod, cfg.KeepAlivePeriod)
	assert.Equal(t, defaultMaxIncomingStreams, cfg.MaxIncomingStreams)
	assert.Equal(t, defaultMaxIncomingUniStreams, cfg.MaxIncomingUniStreams)
	assert.Equal(t, initialStreamReceiveWindow, cfg.InitialStreamReceiveWindow)
	assert.Equal(t, maxStreamReceiveWindow, cfg.MaxStreamReceiveWindow)
	assert.Equal(t, initialConnectionReceiveWindow, cfg.InitialConnectionReceiveWindow)
	assert.Equal(t, maxConnectionReceiveWindow, cfg.MaxConnectionReceiveWindow)
	assert.True(t, cfg.Allow0RTT)
	assert.False(t, cfg.EnableDatagrams)
	assert.Nil(t, cfg.Tracer, "qlog disabled by default")
}

// TestQuicConfig0RTTGate: the operator-facing -allow-0rtt lever must reach
// the listener config — Allow0RTT is the only quic-go switch that decides
// whether captured 0-RTT flights are accepted (replayed) or rejected in
// favor of a full handshake.
func TestQuicConfig0RTTGate(t *testing.T) {
	assert.True(t, QuicConfig(false, true).Allow0RTT, "default (-allow-0rtt) keeps early data")
	assert.False(t, QuicConfig(false, false).Allow0RTT, "disabling -allow-0rtt must reject early data")
}

func TestQuicConfigQlogTracerInstalled(t *testing.T) {
	cfg := QuicConfig(true, false)

	require.NotNil(t, cfg)
	assert.NotNil(t, cfg.Tracer, "qlog enabled must install a Tracer")
}
