package integration

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/YuriyVodyasov/llm-router/internal/egress"
	"github.com/YuriyVodyasov/llm-router/internal/gateway"
	"github.com/YuriyVodyasov/llm-router/internal/ingress"
	"github.com/YuriyVodyasov/llm-router/internal/membership"
	"github.com/YuriyVodyasov/llm-router/internal/mtls"
	"github.com/YuriyVodyasov/llm-router/internal/tunnelfb"
)

// startGatewayEgress binds a real egress role whose Ollama-style requests are
// translated to an OpenAI-compatible provider; it returns the dial address.
func startGatewayEgress(t *testing.T, paths *mtls.DevCertPaths, gw *gateway.Handler) string {
	t.Helper()

	srv, listener, err := egress.Start(egress.Config{
		ListenAddr: "127.0.0.1:0",
		CertFile:   paths.ServerCert,
		KeyFile:    paths.ServerKey,
		CAFile:     paths.CA,
		Allow0RTT:  false,
		Gateway:    gw,
	})
	require.NoError(t, err)

	t.Cleanup(func() { _ = listener.Close() })

	go srv.Serve(t.Context(), listener)

	return listener.Addr().String()
}

// TestRequestCrossesIngressToGatewayOverQUIC proves the full path: an Ollama
// request on the ingress is routed to a gateway node, which translates it to an
// OpenAI-compatible provider and streams the answer back as Ollama NDJSON — no
// wire-format change, only the egress behavior differs.
func TestRequestCrossesIngressToGatewayOverQUIC(t *testing.T) {
	paths, err := mtls.GenerateDevCerts(t.TempDir())
	require.NoError(t, err)

	// A stand-in OpenAI-compatible provider answering /v1/chat/completions.
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/v1/chat/completions", r.URL.Path)
		assert.Equal(t, "Bearer sk-test", r.Header.Get("Authorization"))

		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte("data: " + `{"choices":[{"delta":{"content":"hi"}}]}` + "\n\n"))
		_, _ = w.Write([]byte("data: " + `{"choices":[{"delta":{"content":" there"}}]}` + "\n\n"))
		_, _ = w.Write([]byte("data: [DONE]\n\n"))
	}))
	defer provider.Close()

	gw, gwErr := gateway.New(&gateway.Config{
		BaseURL:  provider.URL,
		APIKey:   "sk-test",
		ModelMap: map[string]string{"gpt": "gpt-4o-mini"},
	})
	require.NoError(t, gwErr)

	egressAddr := startGatewayEgress(t, paths, gw)

	// The gateway node advertises the mapped model name so the router picks it.
	table := membership.New(membership.Config{SelfID: "node-a"})
	table.ApplyNodeState("node-b", egressAddr,
		tunnelfb.NodeStateInfo{
			ID:     "node-b",
			Shared: true,
			Models: []tunnelfb.ModelEntry{{Name: "gpt"}},
		}, 1, time.Now())

	handler, err := ingress.New(ingress.Config{
		CertFile:   paths.ClientCert,
		KeyFile:    paths.ClientKey,
		CAFile:     paths.CA,
		ServerName: "egress",
		Peers:      func() []membership.Peer { return table.Alive(time.Now()) },
	})
	require.NoError(t, err)

	client := httptest.NewServer(handler)
	defer client.Close()

	resp, err := http.Post(client.URL+"/api/chat", "application/json",
		strings.NewReader(`{"model":"gpt","messages":[{"role":"user","content":"hi"}],"stream":true}`))
	require.NoError(t, err)
	defer resp.Body.Close()

	body := readAll(t, resp)

	assert.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Contains(t, body, "\"content\":", "chat NDJSON (message form), not OpenAI")
	assert.Contains(t, body, "hi", "the provider's first delta")
	assert.Contains(t, body, "\"done\":true", "a terminal done event")
}
