package integration

import (
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/YuriyVodyasov/llm-router/internal/ingress"
	"github.com/YuriyVodyasov/llm-router/internal/membership"
	"github.com/YuriyVodyasov/llm-router/internal/mtls"
	"github.com/YuriyVodyasov/llm-router/internal/tunnelfb"
)

// countingListener counts accepted TCP connections on the upstream.
type countingListener struct {
	net.Listener

	accepted atomic.Int32
}

func (l *countingListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err == nil {
		l.accepted.Add(1)
	}

	return conn, err
}

// TestUpstreamConnectionReuse proves the egress keeps one pooled HTTP client
// toward the local Ollama: two sequential proxied requests must ride a
// single upstream TCP connection (keep-alive), not dial per request.
func TestUpstreamConnectionReuse(t *testing.T) {
	paths, err := mtls.GenerateDevCerts(t.TempDir())
	require.NoError(t, err)

	rawLn, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	counting := &countingListener{Listener: rawLn}

	upstream := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/x-ndjson")

		_, _ = w.Write([]byte("{\"done\":true}\n"))
	}))
	upstream.Listener = counting
	upstream.Start()

	t.Cleanup(upstream.Close)

	egressAddr := startEgress(t, paths, upstream.URL)

	table := membership.New(membership.Config{SelfID: "node-a"})
	state := tunnelfb.NodeStateInfo{
		ID:       "node-b",
		Hostname: "gpu-box",
		Shared:   true, // sharing on by default, like a real node
		Models:   []tunnelfb.ModelEntry{{Name: "llama3.2:latest", Size: 2019393189}},
	}
	table.ApplyNodeState("node-b", egressAddr, state, 1, time.Now())

	handler, err := ingress.New(ingress.Config{
		CertFile:   paths.ClientCert,
		KeyFile:    paths.ClientKey,
		CAFile:     paths.CA,
		ServerName: "egress",
		Peers:      func() []membership.Peer { return table.Alive(time.Now()) },
	})
	require.NoError(t, err)

	client := httptest.NewServer(handler)
	t.Cleanup(client.Close)

	for range 2 {
		resp, postErr := http.Post(client.URL+"/api/generate", "application/json",
			strings.NewReader(`{"model":"llama3.2","prompt":"hi"}`))
		require.NoError(t, postErr)

		_, readErr := readAllAndClose(t, resp)
		require.NoError(t, readErr)
		require.Equal(t, http.StatusOK, resp.StatusCode)
	}

	assert.EqualValues(t, 1, counting.accepted.Load(),
		"sequential requests must reuse one upstream keep-alive connection")
}

// readAllAndClose drains and closes the body so the keep-alive conn returns
// to the pool for the next request.
func readAllAndClose(t *testing.T, resp *http.Response) (string, error) {
	t.Helper()

	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)

	return string(body), err
}
