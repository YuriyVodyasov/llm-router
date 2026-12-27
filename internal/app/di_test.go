package app

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/YuriyVodyasov/llm-router/internal/gateway"
)

// testLegacyFlags builds a nodeFlags in pure legacy (-no-cluster) mode with
// the gateway disabled and no metrics. Only the fields the safe getters read
// are set; the rest stay nil (never touched in this mode).
func testLegacyFlags() *nodeFlags {
	noCluster := true
	metricsAddr := ""
	gatewayEnabled := false
	gatewayBaseURL := ""
	gatewayModels := ""
	gatewayAPIKeyFile := ""

	return &nodeFlags{
		noCluster:         &noCluster,
		metricsAddr:       &metricsAddr,
		gateway:           &gatewayEnabled,
		gatewayBaseURL:    &gatewayBaseURL,
		gatewayModels:     &gatewayModels,
		gatewayAPIKeyFile: &gatewayAPIKeyFile,
	}
}

// TestLegacyModeSkipsUnusedDeps verifies the lazy container never builds a
// dependency the legacy mode does not use: no cluster, no console, no
// metrics server, no gateway handler, no egress control adapter.
func TestLegacyModeSkipsUnusedDeps(t *testing.T) {
	di := newDIContainer(testLegacyFlags())

	require.Nil(t, di.cluster(context.Background()), "legacy mode must not build the cluster")
	require.Nil(t, di.consoleStopper(context.Background()), "legacy mode must not build the console")
	require.Nil(t, di.metricsStopper(context.Background()), "empty -metrics must not start the metrics server")
	require.Equal(t, gateway.Setup{}, di.gatewaySetup(), "disabled gateway must not build a handler")
	require.Nil(t, di.egressControl(nil), "legacy mode must not build an egress control adapter")
}

// TestListenPort verifies the listen-address port extraction.
func TestListenPort(t *testing.T) {
	tests := []struct {
		name    string
		addr    string
		want    int
		wantErr bool
	}{
		{name: "host:port", addr: "0.0.0.0:4433", want: 4433},
		{name: "empty host", addr: ":4433", want: 4433},
		{name: "bad port", addr: "127.0.0.1:notaport", wantErr: true},
		{name: "missing port", addr: "127.0.0.1", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := listenPort(tt.addr)

			if tt.wantErr {
				require.Error(t, err)

				return
			}

			require.NoError(t, err)
			require.Equal(t, tt.want, got)
		})
	}
}
