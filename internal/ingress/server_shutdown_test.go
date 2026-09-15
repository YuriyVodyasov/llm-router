package ingress

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/YuriyVodyasov/llm-router/internal/mtls"
)

// freePort grabs an ephemeral TCP port and releases it; a small race window
// remains, acceptable for tests.
func freeTCPPort(t *testing.T) string {
	t.Helper()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	addr := ln.Addr().String()
	require.NoError(t, ln.Close())

	return addr
}

func TestRunStopsOnContextCancel(t *testing.T) {
	paths, err := mtls.GenerateDevCerts(t.TempDir())
	require.NoError(t, err)

	cfg := Config{
		HTTPListen: freeTCPPort(t),
		EgressAddr: "127.0.0.1:1", // legacy mode: nothing dials during the test
		CertFile:   paths.ClientCert,
		KeyFile:    paths.ClientKey,
		CAFile:     paths.CA,
		ServerName: "egress",
	}

	ctx, cancel := context.WithCancel(context.Background())

	runErrs := make(chan error, 1)
	go func() {
		runErrs <- Run(ctx, cfg)
	}()

	cancel()

	select {
	case err := <-runErrs:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return after context cancel")
	}
}

// TestRunReleasesMetricsPortOnCancel proves the metrics goroutine is joined on
// shutdown: after a clean stop, a second Run on the very same MetricsAddr binds
// cleanly. Before the join the metrics server kept its socket until its own
// (unjoined) drain, so the rebind raced "address in use".
func TestRunReleasesMetricsPortOnCancel(t *testing.T) {
	paths, err := mtls.GenerateDevCerts(t.TempDir())
	require.NoError(t, err)

	base := func() Config {
		return Config{
			HTTPListen:  freeTCPPort(t),
			MetricsAddr: freeTCPPort(t),
			EgressAddr:  "127.0.0.1:1", // legacy mode: nothing dials during the test
			CertFile:    paths.ClientCert,
			KeyFile:     paths.ClientKey,
			CAFile:      paths.CA,
			ServerName:  "egress",
		}
	}

	for range 2 {
		cfg := base()

		ctx, cancel := context.WithCancel(context.Background())

		runErrs := make(chan error, 1)
		go func() {
			runErrs <- Run(ctx, cfg)
		}()

		// Wait until the metrics server is up so the rebind below is meaningful.
		deadline := time.Now().Add(3 * time.Second)
		for {
			if time.Now().After(deadline) {
				cancel()

				t.Fatal("metrics server did not come up in time")
			}

			conn, err := net.DialTimeout("tcp", cfg.MetricsAddr, 100*time.Millisecond)
			if err == nil {
				_ = conn.Close()

				break
			}

			time.Sleep(5 * time.Millisecond)
		}

		cancel()

		select {
		case err := <-runErrs:
			require.NoError(t, err)
		case <-time.After(10 * time.Second):
			t.Fatal("Run did not return after context cancel")
		}
	}
}
