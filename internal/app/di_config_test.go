package app

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/YuriyVodyasov/llm-router/internal/mtls"
)

// testLegacyConfigFlags builds a legacy (-no-cluster) nodeFlags with real
// cert paths (from GenerateDevCerts) and explicit values for every field the
// legacy getters read. Gateway disabled, metrics off.
func testLegacyConfigFlags(t *testing.T, certs *mtls.DevCertPaths) *nodeFlags {
	t.Helper()

	noCluster := true
	metricsAddr := ""
	gatewayEnabled := false
	gatewayBaseURL := ""
	gatewayModels := ""
	gatewayAPIKeyFile := ""
	httpListen := ":11434"
	egressAddr := "127.0.0.1:4433"
	listen := "0.0.0.0:4433"
	ollamaURL := "http://127.0.0.1:11434"
	serverName := "egress"
	maxBody := int64(1024)
	qlog := false
	allow0RTT := true
	noIngress := false
	noEgress := false

	return &nodeFlags{
		noCluster:         &noCluster,
		metricsAddr:       &metricsAddr,
		gateway:           &gatewayEnabled,
		gatewayBaseURL:    &gatewayBaseURL,
		gatewayModels:     &gatewayModels,
		gatewayAPIKeyFile: &gatewayAPIKeyFile,
		httpListen:        &httpListen,
		egressAddr:        &egressAddr,
		listen:            &listen,
		ollamaURL:         &ollamaURL,
		serverCert:        &certs.ServerCert,
		serverKey:         &certs.ServerKey,
		clientCert:        &certs.ClientCert,
		clientKey:         &certs.ClientKey,
		ca:                &certs.CA,
		serverName:        &serverName,
		maxBody:           &maxBody,
		qlog:              &qlog,
		allow0RTT:         &allow0RTT,
		noIngress:         &noIngress,
		noEgress:          &noEgress,
	}
}

// TestIngressConfigLegacy verifies the legacy ingress config carries the
// flags and the shared peer-conn cache.
func TestIngressConfigLegacy(t *testing.T) {
	certs, err := mtls.GenerateDevCerts(t.TempDir())
	require.NoError(t, err)

	di := newDIContainer(testLegacyConfigFlags(t, certs))

	cfg, err := di.ingressConfig(context.Background())
	require.NoError(t, err)

	require.Equal(t, ":11434", cfg.HTTPListen)
	require.Equal(t, "127.0.0.1:4433", cfg.EgressAddr)
	require.Equal(t, certs.ClientCert, cfg.CertFile)
	require.Equal(t, certs.ClientKey, cfg.KeyFile)
	require.Equal(t, certs.CA, cfg.CAFile)
	require.Equal(t, "egress", cfg.ServerName)
	require.Equal(t, int64(1024), cfg.MaxBody)
	require.False(t, cfg.EnableQlog)
	require.Empty(t, cfg.MetricsAddr)
	require.NotNil(t, cfg.PeerConns, "legacy mode must build a peer-conn cache")
	require.Nil(t, cfg.SelfID, "legacy mode has no router-mode providers")
	require.Nil(t, cfg.Peers)
	require.Nil(t, cfg.RoutingTable)
	require.Nil(t, cfg.ObservePeerLoad)
	require.Nil(t, cfg.RecordEvent)
}

// TestEgressConfigLegacy verifies the legacy egress config: attach/control
// are nil, the disabled gateway yields no handler.
func TestEgressConfigLegacy(t *testing.T) {
	certs, err := mtls.GenerateDevCerts(t.TempDir())
	require.NoError(t, err)

	di := newDIContainer(testLegacyConfigFlags(t, certs))

	cfg, err := di.egressConfig(context.Background())
	require.NoError(t, err)

	require.Equal(t, "0.0.0.0:4433", cfg.ListenAddr)
	require.Equal(t, "http://127.0.0.1:11434", cfg.OllamaURL)
	require.Equal(t, certs.ServerCert, cfg.CertFile)
	require.Equal(t, certs.ServerKey, cfg.KeyFile)
	require.Equal(t, certs.CA, cfg.CAFile)
	require.True(t, cfg.Allow0RTT)
	require.False(t, cfg.EnableQlog)
	require.Empty(t, cfg.MetricsAddr)
	require.Nil(t, cfg.Control)
	require.Nil(t, cfg.Attach)
	require.Nil(t, cfg.Gateway, "disabled gateway must not build a handler")
}

// TestGatewaySetupEnabled builds a real gateway handler from a temp key file
// and verifies the sorted advertised model names; the result is cached.
func TestGatewaySetupEnabled(t *testing.T) {
	keyFile := filepath.Join(t.TempDir(), "key.txt")
	require.NoError(t, os.WriteFile(keyFile, []byte("test-key\n"), 0o600))

	gatewayEnabled := true
	baseURL := "https://api.openai.com"
	models := "gpt=gpt-4o,llama3.2:70b=llama3.1"

	flags := &nodeFlags{
		gateway:           &gatewayEnabled,
		gatewayBaseURL:    &baseURL,
		gatewayModels:     &models,
		gatewayAPIKeyFile: &keyFile,
	}
	di := newDIContainer(flags)

	setup, err := di.gatewaySetup()
	require.NoError(t, err)

	require.NotNil(t, setup.Handler)
	require.Equal(t, []string{"gpt", "llama3.2:70b"}, setup.Models)

	// Second call returns the cached setup, not a rebuild.
	setup2, err := di.gatewaySetup()
	require.NoError(t, err)
	require.Same(t, setup.Handler, setup2.Handler, "the setup must be cached")
}

// TestPeerConns verifies the client mTLS load + cache wiring (OnDial/OnDrop
// hooks set) and that the result is cached.
func TestPeerConns(t *testing.T) {
	certs, err := mtls.GenerateDevCerts(t.TempDir())
	require.NoError(t, err)

	di := newDIContainer(testLegacyConfigFlags(t, certs))

	cache, err := di.peerConns()
	require.NoError(t, err)

	require.NotNil(t, cache)
	require.NotNil(t, cache.OnDial, "the cache must observe dial attempts")
	require.NotNil(t, cache.OnDrop, "the cache must observe drops")

	// The hooks must be safe to fire (they increment metrics counters).
	cache.OnDial(false)
	cache.OnDial(true)
	cache.OnDrop()

	cache2, err := di.peerConns()
	require.NoError(t, err)
	require.Same(t, cache, cache2, "the cache must be reused")
}

// TestMetricsStopperNonEmpty starts the metrics server on an ephemeral port
// and drains it via the stopper.
func TestMetricsStopperNonEmpty(t *testing.T) {
	metricsAddr := "127.0.0.1:0"

	flags := &nodeFlags{metricsAddr: &metricsAddr}
	di := newDIContainer(flags)

	stopper := di.metricsStopper(context.Background())

	require.NotNil(t, stopper)

	stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	require.NoError(t, stopper(stopCtx))
}
