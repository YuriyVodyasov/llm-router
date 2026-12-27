package egress

import (
	"context"
	"net"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/YuriyVodyasov/llm-router/internal/mtls"
	"github.com/YuriyVodyasov/llm-router/internal/transport"
)

// addrSink collects the bound addresses the OnListening hook reports.
type addrSink struct {
	mu    sync.Mutex
	addrs map[string]string
}

func (s *addrSink) hook(kind, addr string) {
	s.mu.Lock()
	s.addrs[kind] = addr
	s.mu.Unlock()
}

func (s *addrSink) addr(kind string) string {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.addrs[kind]
}

// waitMetricsAddr polls the sink until the metrics listener is bound; the
// hook fires only after the bind, so a returned addr proves the listener is
// up. On timeout it cancels the run and fails the test.
func waitMetricsAddr(t *testing.T, sink *addrSink, cancel context.CancelFunc) string {
	t.Helper()

	deadline := time.Now().Add(3 * time.Second)

	for time.Now().Before(deadline) {
		if addr := sink.addr("metrics"); addr != "" {
			return addr
		}

		time.Sleep(5 * time.Millisecond)
	}

	cancel()

	t.Fatal("metrics server did not come up in time")

	return ""
}

func TestRunStopsOnContextCancel(t *testing.T) {
	paths, err := mtls.GenerateDevCerts(t.TempDir())
	require.NoError(t, err)

	cfg := Config{
		ListenAddr: "127.0.0.1:0",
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

	sink := &addrSink{addrs: map[string]string{}}

	cfg := Config{
		ListenAddr:  "127.0.0.1:0",
		MetricsAddr: "127.0.0.1:0",
		OllamaURL:   "http://127.0.0.1:1",
		CertFile:    paths.ServerCert,
		KeyFile:     paths.ServerKey,
		CAFile:      paths.CA,
		OnListening: sink.hook,
	}

	ctx, cancel := context.WithCancel(context.Background())

	runErrs := make(chan error, 1)
	go func() {
		runErrs <- Run(ctx, cfg)
	}()

	metricsAddr := waitMetricsAddr(t, sink, cancel)

	// Let the metrics server start, then stop.
	conn, err := net.DialTimeout("tcp", metricsAddr, 100*time.Millisecond)
	require.NoError(t, err)
	_ = conn.Close()

	cancel()

	select {
	case err := <-runErrs:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not return after context cancel")
	}

	// The port is released: a second Run on the same MetricsAddr binds.
	// The hook fires only after the bind, so waiting for it proves the
	// rebind actually happened (a failed bind never fires the hook).
	sink2 := &addrSink{addrs: map[string]string{}}

	cfg2 := cfg
	cfg2.MetricsAddr = metricsAddr
	cfg2.OnListening = sink2.hook

	ctx2, cancel2 := context.WithCancel(context.Background())

	runErrs2 := make(chan error, 1)
	go func() {
		runErrs2 <- Run(ctx2, cfg2)
	}()

	waitMetricsAddr(t, sink2, cancel2)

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
	assert.Equal(t, transport.UpstreamHeaderTimeout, tr.ResponseHeaderTimeout)
}
