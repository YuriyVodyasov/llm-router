package egress

import (
	"context"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/YuriyVodyasov/llm-router/internal/mtls"
)

// freeUDPPort grabs an ephemeral UDP port and releases it; a small race
// window remains, acceptable for tests.
func freeUDPPort(t *testing.T) string {
	t.Helper()

	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	require.NoError(t, err)

	addr := pc.LocalAddr().String()
	require.NoError(t, pc.Close())

	return addr
}

// freeTCPPort grabs an ephemeral TCP port and releases it; a small race
// window remains, acceptable for tests.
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
		ListenAddr: freeUDPPort(t),
		OllamaURL:  "http://127.0.0.1:1",
		CertFile:   paths.ServerCert,
		KeyFile:    paths.ServerKey,
		CAFile:     paths.CA,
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
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not return after context cancel")
	}
}

// TestRunReleasesMetricsPortOnCancel proves the metrics goroutine is joined on
// shutdown: after Run returns its port is closed, so a second Run on the very
// same MetricsAddr binds cleanly. Before the join the metrics server kept its
// socket until its own (unjoined) drain, so the rebind raced "address in use".
func TestRunReleasesMetricsPortOnCancel(t *testing.T) {
	paths, err := mtls.GenerateDevCerts(t.TempDir())
	require.NoError(t, err)

	cfg := Config{
		ListenAddr:  freeUDPPort(t),
		MetricsAddr: freeTCPPort(t),
		OllamaURL:   "http://127.0.0.1:1",
		CertFile:    paths.ServerCert,
		KeyFile:     paths.ServerKey,
		CAFile:      paths.CA,
	}

	ctx, cancel := context.WithCancel(context.Background())

	runErrs := make(chan error, 1)
	go func() {
		runErrs <- Run(ctx, cfg)
	}()

	// Let the metrics server start, then stop.
	var started bool

	deadline := time.Now().Add(3 * time.Second)
	for !started {
		if time.Now().After(deadline) {
			t.Fatal("metrics server did not come up in time")
		}

		conn, err := net.DialTimeout("tcp", cfg.MetricsAddr, 100*time.Millisecond)
		if err == nil {
			_ = conn.Close()
			started = true
		} else {
			time.Sleep(5 * time.Millisecond)
		}
	}

	cancel()

	select {
	case err := <-runErrs:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not return after context cancel")
	}

	// The port is released: a second Run on the same MetricsAddr binds.
	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()

	runErrs2 := make(chan error, 1)
	go func() {
		runErrs2 <- Run(ctx2, cfg)
	}()

	cancel2()

	select {
	case err := <-runErrs2:
		require.NoError(t, err, "second Run on the same metrics address failed")
	case <-time.After(10 * time.Second):
		t.Fatal("second Run did not return after context cancel")
	}
}

// TestStartUpstreamClientHasHeaderTimeout locks the wiring of the upstream
// client: overall timeout stays zero for endless streams, header wait is
// bounded.
func TestStartUpstreamClientHasHeaderTimeout(t *testing.T) {
	paths, err := mtls.GenerateDevCerts(t.TempDir())
	require.NoError(t, err)

	srv, _, err := Start(Config{
		ListenAddr: "127.0.0.1:0",
		OllamaURL:  "http://127.0.0.1:1",
		CertFile:   paths.ServerCert,
		KeyFile:    paths.ServerKey,
		CAFile:     paths.CA,
	})
	require.NoError(t, err)

	tr, ok := srv.upstream.Transport.(*http.Transport)
	require.True(t, ok, "upstream client must use an owned Transport")

	assert.Zero(t, srv.upstream.Timeout)
	assert.Equal(t, upstreamHeaderTimeout, tr.ResponseHeaderTimeout)
}
