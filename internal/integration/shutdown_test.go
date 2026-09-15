package integration

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/YuriyVodyasov/llm-router/internal/egress"
	"github.com/YuriyVodyasov/llm-router/internal/ingress"
	"github.com/YuriyVodyasov/llm-router/internal/mtls"
)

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

// TestShutdownDrainsInflightRequest proves graceful shutdown end-to-end: a
// request that is mid-flight through the tunnel when the roles' context is
// canceled still completes, and both roles unwind cleanly afterwards.
func TestShutdownDrainsInflightRequest(t *testing.T) {
	paths, err := mtls.GenerateDevCerts(t.TempDir())
	require.NoError(t, err)

	const upstreamDelay = 400 * time.Millisecond

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		time.Sleep(upstreamDelay)
		w.Header().Set("Content-Type", "application/json")

		_, _ = io.WriteString(w, `{"model":"drain-test"}`)
	}))
	defer upstream.Close()

	quicAddr := freeUDPPort(t)
	httpAddr := freeTCPPort(t)

	rootCtx, cancel := context.WithCancel(context.Background())

	runErrs := make(chan error, 2)

	go func() {
		runErrs <- egress.Run(rootCtx, egress.Config{
			ListenAddr: quicAddr,
			OllamaURL:  upstream.URL,
			CertFile:   paths.ServerCert,
			KeyFile:    paths.ServerKey,
			CAFile:     paths.CA,
			Allow0RTT:  false,
		})
	}()

	go func() {
		runErrs <- ingress.Run(rootCtx, ingress.Config{
			HTTPListen: httpAddr,
			EgressAddr: quicAddr,
			CertFile:   paths.ClientCert,
			KeyFile:    paths.ClientKey,
			CAFile:     paths.CA,
			ServerName: "egress",
		})
	}()

	// Wait until the HTTP side accepts before firing the request.
	waitHTTPOrFail(t, httpAddr)

	type httpResult struct {
		status int
		body   string
		err    error
	}

	respCh := make(chan httpResult, 1)

	go func() {
		// The client itself must NOT hang off rootCtx: we are testing that
		// the server side drains the request even though its own context
		// was canceled.
		target := "http://" + httpAddr + "/api/tags"

		req, reqErr := http.NewRequestWithContext(context.Background(), http.MethodGet, target, http.NoBody)
		if reqErr != nil {
			respCh <- httpResult{err: reqErr}

			return
		}

		resp, doErr := http.DefaultClient.Do(req)
		if doErr != nil {
			respCh <- httpResult{err: doErr}

			return
		}

		defer resp.Body.Close()

		body, readErr := io.ReadAll(resp.Body)
		respCh <- httpResult{status: resp.StatusCode, body: string(body), err: readErr}
	}()

	// Let the request reach the sleeping upstream, then pull the plug.
	time.Sleep(150 * time.Millisecond)
	cancel()

	select {
	case got := <-respCh:
		require.NoError(t, got.err)
		require.Equal(t, http.StatusOK, got.status)
		require.Contains(t, got.body, "drain-test")
	case <-time.After(10 * time.Second):
		t.Fatal("in-flight request did not complete during shutdown")
	}

	for range 2 {
		select {
		case err := <-runErrs:
			require.NoError(t, err)
		case <-time.After(15 * time.Second):
			t.Fatal("role did not return after context cancel")
		}
	}
}

// waitHTTPOrFail polls the TCP address until something accepts.
func waitHTTPOrFail(t *testing.T, addr string) {
	t.Helper()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		conn, dialErr := net.DialTimeout("tcp", addr, 100*time.Millisecond)
		if dialErr == nil {
			_ = conn.Close()

			return
		}

		time.Sleep(25 * time.Millisecond)
	}

	t.Fatalf("ingress HTTP never came up on %s", addr)
}
