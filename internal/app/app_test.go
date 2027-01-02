package app

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/YuriyVodyasov/llm-router/internal/mtls"
	"github.com/YuriyVodyasov/llm-router/pkg/closer"
)

// TestShutdownOnSignalSignalPath: a canceled root context takes the signal
// branch, CloseALL runs (side effect observed) and the exit code is 0.
func TestShutdownOnSignalSignalPath(t *testing.T) {
	rootCtx, cancel := context.WithCancel(context.Background())

	closed := false
	shutdownCloser := closer.New()
	shutdownCloser.Register("probe", time.Second, func(context.Context) error {
		closed = true

		return nil
	})

	stopSignals := func() {}
	roleErrCh := make(chan error, 2)

	cancel() // signal path

	code := shutdownOnSignal(rootCtx, stopSignals, shutdownCloser, roleErrCh, 0)

	require.Equal(t, 0, code)
	require.True(t, closed, "CloseALL must run on the signal path")
}

// TestShutdownOnSignalRoleError: a role that returns on its own makes the
// node exit 1, even though no signal arrived.
func TestShutdownOnSignalRoleError(t *testing.T) {
	rootCtx := context.Background()

	shutdownCloser := closer.New()
	roleErrCh := make(chan error, 1)
	roleErrCh <- errors.New("egress died")

	code := shutdownOnSignal(rootCtx, func() {}, shutdownCloser, roleErrCh, 0)

	require.Equal(t, 1, code)
}

// TestShutdownOnSignalCloseAllError: a failing shutdown step makes the node
// exit 1 even on the clean signal path.
func TestShutdownOnSignalCloseAllError(t *testing.T) {
	rootCtx, cancel := context.WithCancel(context.Background())

	shutdownCloser := closer.New()
	shutdownCloser.Register("broken", time.Second, func(context.Context) error {
		return errors.New("step failed")
	})

	cancel() // signal path; no roles started

	code := shutdownOnSignal(rootCtx, func() {}, shutdownCloser, make(chan error, 2), 0)

	require.Equal(t, 1, code)
}

// TestRegisterShutdownStepsLegacy: legacy mode registers no ordered steps, so
// CloseALL is a no-op and returns nil.
func TestRegisterShutdownStepsLegacy(t *testing.T) {
	flags := testLegacyFlags()
	a := &App{
		flags:          flags,
		di:             newDIContainer(flags),
		shutdownCloser: closer.New(),
	}

	require.NoError(t, a.registerShutdownSteps(context.Background()))

	require.NoError(t, a.shutdownCloser.CloseALL(context.Background()))
}

// TestRoleConfigsLegacy verifies the legacy role configs carry the flags and
// a shared peer-conn cache; the no-role cases stay zero.
func TestRoleConfigsLegacy(t *testing.T) {
	certsDir := t.TempDir()

	certs, err := mtls.GenerateDevCerts(certsDir)
	require.NoError(t, err)

	flags := testLegacyConfigFlags(t, certs)

	tests := []struct {
		name      string
		noIngress bool
		noEgress  bool
	}{
		{name: "both roles", noIngress: false, noEgress: false},
		{name: "ingress only", noIngress: false, noEgress: true},
		{name: "egress only", noIngress: true, noEgress: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			flags.noIngress = &tt.noIngress
			flags.noEgress = &tt.noEgress

			a := &App{
				flags: flags,
				di:    newDIContainer(flags),
			}

			ingressCfg, egressCfg, err := a.roleConfigs(context.Background())
			require.NoError(t, err)

			if tt.noIngress {
				require.Empty(t, ingressCfg.HTTPListen)
			} else {
				require.Equal(t, ":11434", ingressCfg.HTTPListen)
				require.Equal(t, "127.0.0.1:4433", ingressCfg.EgressAddr)
				require.Equal(t, certs.ClientCert, ingressCfg.CertFile)
				require.Equal(t, certs.ClientKey, ingressCfg.KeyFile)
				require.Equal(t, certs.CA, ingressCfg.CAFile)
				require.Equal(t, "egress", ingressCfg.ServerName)
				require.Equal(t, int64(1024), ingressCfg.MaxBody)
				require.False(t, ingressCfg.EnableQlog)
				require.NotNil(t, ingressCfg.PeerConns, "legacy mode must share the peer-conn cache")
			}

			if tt.noEgress {
				require.Empty(t, egressCfg.ListenAddr)
			} else {
				require.Equal(t, "0.0.0.0:4433", egressCfg.ListenAddr)
				require.Equal(t, "http://127.0.0.1:11434", egressCfg.OllamaURL)
				require.Equal(t, certs.ServerCert, egressCfg.CertFile)
				require.Equal(t, certs.ServerKey, egressCfg.KeyFile)
				require.Equal(t, certs.CA, egressCfg.CAFile)
				require.True(t, egressCfg.Allow0RTT)
				require.False(t, egressCfg.EnableQlog)
				require.Nil(t, egressCfg.Control)
				require.Nil(t, egressCfg.Attach)
				require.Nil(t, egressCfg.Gateway, "disabled gateway must not build a handler")
			}
		})
	}
}

// TestDefaultRoleRunner wires the real role entrypoints.
func TestDefaultRoleRunner(t *testing.T) {
	runner := defaultRoleRunner()

	require.NotNil(t, runner.egress)
	require.NotNil(t, runner.ingress)
}
