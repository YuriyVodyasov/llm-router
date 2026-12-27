package integration

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/YuriyVodyasov/llm-router/internal/egress"
	"github.com/YuriyVodyasov/llm-router/internal/ingress"
	"github.com/YuriyVodyasov/llm-router/internal/mtls"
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

// waitAddr polls the sink until kind is reported; the hook fires only after
// the bind, so a returned addr proves the listener is up.
func waitAddr(t *testing.T, sink *addrSink, kind string) string {
	t.Helper()

	deadline := time.Now().Add(5 * time.Second)

	for time.Now().Before(deadline) {
		if addr := sink.addr(kind); addr != "" {
			return addr
		}

		time.Sleep(5 * time.Millisecond)
	}

	t.Fatalf("listener %q did not come up in time", kind)

	return ""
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

	rootCtx, cancel := context.WithCancel(context.Background())

	runErrs := make(chan error, 2)

	egressSink := &addrSink{addrs: map[string]string{}}

	go func() {
		runErrs <- egress.Run(rootCtx, egress.Config{
			ListenAddr:  "127.0.0.1:0",
			OllamaURL:   upstream.URL,
			CertFile:    paths.ServerCert,
			KeyFile:     paths.ServerKey,
			CAFile:      paths.CA,
			Allow0RTT:   false,
			OnListening: egressSink.hook,
		})
	}()

	// The egress role binds an ephemeral QUIC port; read the actual address
	// from the hook and hand it to the ingress role as its EgressAddr.
	quicAddr := waitAddr(t, egressSink, "quic")

	ingressSink := &addrSink{addrs: map[string]string{}}

	go func() {
		runErrs <- ingress.Run(rootCtx, ingress.Config{
			HTTPListen:  "127.0.0.1:0",
			EgressAddr:  quicAddr,
			CertFile:    paths.ClientCert,
			KeyFile:     paths.ClientKey,
			CAFile:      paths.CA,
			ServerName:  "egress",
			OnListening: ingressSink.hook,
		})
	}()

	// Wait until the HTTP side accepts before firing the request.
	httpAddr := waitAddr(t, ingressSink, "http")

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
