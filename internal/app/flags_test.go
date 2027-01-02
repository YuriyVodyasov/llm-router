package app

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/YuriyVodyasov/llm-router/internal/ingress"
)

// TestRegisterFlagsDefaults verifies the flag defaults. Called exactly once:
// registerFlags registers on the global flag.CommandLine, so a second call
// would panic.
func TestRegisterFlagsDefaults(t *testing.T) {
	flags := registerFlags()

	require.Equal(t, "0.0.0.0:4433", *flags.listen)
	require.Equal(t, "http://127.0.0.1:11434", *flags.ollamaURL)
	require.Equal(t, ":11434", *flags.httpListen)
	require.Equal(t, "127.0.0.1:4433", *flags.egressAddr)
	require.Equal(t, "certs/server.crt", *flags.serverCert)
	require.Equal(t, "certs/server.key", *flags.serverKey)
	require.Equal(t, "certs/client.crt", *flags.clientCert)
	require.Equal(t, "certs/client.key", *flags.clientKey)
	require.Equal(t, "certs/ca.crt", *flags.ca)
	require.Equal(t, "egress", *flags.serverName)
	require.Equal(t, ingress.MaxBodyDefault, *flags.maxBody)
	require.Equal(t, ":9090", *flags.metricsAddr)
	require.False(t, *flags.qlog)
	require.True(t, *flags.allow0RTT)
	require.False(t, *flags.noEgress)
	require.False(t, *flags.noIngress)
	require.False(t, *flags.genCerts)

	require.False(t, *flags.noCluster)
	require.Equal(t, "node.db", *flags.dbPath)
	require.Equal(t, defaultDiscoveryPort, *flags.discoveryPort)
	require.False(t, *flags.userMachine)
	require.Equal(t, "127.0.0.1:8081", *flags.consoleAddr)
	require.Equal(t, "info", *flags.logLevel)

	require.Empty(t, *flags.consoleUser)
	require.Empty(t, *flags.consolePasswordFile)
	require.Empty(t, *flags.consoleCert)
	require.Empty(t, *flags.consoleKey)

	require.False(t, *flags.gateway)
	require.Empty(t, *flags.gatewayBaseURL)
	require.Empty(t, *flags.gatewayModels)
	require.Empty(t, *flags.gatewayAPIKeyFile)
}
