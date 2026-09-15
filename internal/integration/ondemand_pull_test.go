package integration

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/YuriyVodyasov/llm-router/internal/ingress"
	"github.com/YuriyVodyasov/llm-router/internal/membership"
	"github.com/YuriyVodyasov/llm-router/internal/mtls"
	"github.com/YuriyVodyasov/llm-router/internal/tunnelfb"
)

// scriptedPeer mimics an Ollama that lacks a model until it has been pulled:
// generate answers 404 "not found" before the first /api/pull and succeeds
// after it.
type scriptedPeer struct {
	*httptest.Server

	mu         sync.Mutex
	pulls      int
	generates  int
	gotThePull bool
}

func newScriptedPeer(t *testing.T) *scriptedPeer {
	t.Helper()

	p := &scriptedPeer{}

	p.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p.mu.Lock()
		defer p.mu.Unlock()

		switch r.URL.Path {
		case "/api/pull":
			p.pulls++
			p.gotThePull = true

			w.Header().Set("Content-Type", "application/x-ndjson")

			_, _ = w.Write([]byte("{\"status\":\"pulling\"}\n{\"status\":\"success\"}\n"))

		case "/api/generate":
			p.generates++

			w.Header().Set("Content-Type", "application/json")

			if p.gotThePull {
				_, _ = w.Write([]byte("{\"response\":\"ok\",\"done\":true}"))

				return
			}

			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte("{\"error\":\"model \\\"llama3.2\\\" not found, try pulling it first\"}"))
		}
	}))

	t.Cleanup(p.Close)

	return p
}

// TestAutoPullAtRemotePeerOnModelNotFound proves lazy pulling: when the
// serving peer's Ollama misses the model, the ingress pulls it THERE over
// the tunnel and replays the request once — the client just sees success.
func TestAutoPullAtRemotePeerOnModelNotFound(t *testing.T) {
	paths, err := mtls.GenerateDevCerts(t.TempDir())
	require.NoError(t, err)

	// The local Ollama never gets touched in this scenario: the model is
	// unknown everywhere and an alive peer exists, so routing picks remote.
	local := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("{\"done\":true}\n"))
	}))
	defer local.Close()

	peer := newScriptedPeer(t)

	egressAddr := startEgress(t, paths, peer.URL)

	table := membership.New(membership.Config{SelfID: "node-a"})
	table.ApplyNodeState("node-b", egressAddr,
		tunnelfb.NodeStateInfo{ID: "node-b", Hostname: "gpu-box", Shared: true}, 1, time.Now())

	handler, err := ingress.New(ingress.Config{
		LocalOllamaURL: local.URL,
		SelfModels:     func() []tunnelfb.ModelEntry { return nil },
		Peers:          func() []membership.Peer { return table.Alive(time.Now()) },
		CertFile:       paths.ClientCert,
		KeyFile:        paths.ClientKey,
		CAFile:         paths.CA,
		ServerName:     "egress",
	})
	require.NoError(t, err)

	client := httptest.NewServer(handler)
	t.Cleanup(client.Close)

	resp, err := http.Post(client.URL+"/api/generate", "application/json",
		strings.NewReader(`{"model":"llama3.2","prompt":"hi"}`))
	require.NoError(t, err)

	body, err := readAllAndClose(t, resp)
	require.NoError(t, err)

	require.Equal(t, http.StatusOK, resp.StatusCode, "the retried request must succeed")
	assert.Contains(t, body, "\"done\":true")

	assert.Equal(t, 1, peer.pulls, "exactly one on-demand pull at the peer")
	assert.GreaterOrEqual(t, peer.generates, 2, "original attempt plus the replay")
}

// TestAutoPullSkipsOversizedNotFound proves the buffering cap on tunneled
// error bodies: a 404 larger than the buffer cap is streamed through
// byte-intact and triggers no pull attempt.
func TestAutoPullSkipsOversizedNotFound(t *testing.T) {
	paths, err := mtls.GenerateDevCerts(t.TempDir())
	require.NoError(t, err)

	var (
		mu       sync.Mutex
		pullHits int
	)

	bigBody := `{"error":"model \"llama3.2\" not found, try pulling it first","pad":"` +
		strings.Repeat("x", 17<<20) + `"}`

	peerUpstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")

		if r.URL.Path == "/api/pull" {
			mu.Lock()
			pullHits++
			mu.Unlock()

			_, _ = w.Write([]byte("{\"status\":\"success\"}\n"))

			return
		}

		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(bigBody))
	}))
	defer peerUpstream.Close()

	local := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("{\"done\":true}\n"))
	}))
	defer local.Close()

	egressAddr := startEgress(t, paths, peerUpstream.URL)

	table := membership.New(membership.Config{SelfID: "node-a"})
	table.ApplyNodeState("node-b", egressAddr,
		tunnelfb.NodeStateInfo{ID: "node-b", Hostname: "gpu-box", Shared: true}, 1, time.Now())

	handler, err := ingress.New(ingress.Config{
		LocalOllamaURL: local.URL,
		SelfModels:     func() []tunnelfb.ModelEntry { return nil },
		Peers:          func() []membership.Peer { return table.Alive(time.Now()) },
		CertFile:       paths.ClientCert,
		KeyFile:        paths.ClientKey,
		CAFile:         paths.CA,
		ServerName:     "egress",
	})
	require.NoError(t, err)

	client := httptest.NewServer(handler)
	t.Cleanup(client.Close)

	resp, err := http.Post(client.URL+"/api/generate", "application/json",
		strings.NewReader(`{"model":"llama3.2","prompt":"hi"}`))
	require.NoError(t, err)

	raw, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())

	require.Equal(t, http.StatusNotFound, resp.StatusCode)
	assert.Len(t, raw, len(bigBody), "oversized error must reach the client intact")
	assert.Equal(t, bigBody, string(raw), "byte-for-byte")

	mu.Lock()
	defer mu.Unlock()

	assert.Zero(t, pullHits, "an unbufferable error must not trigger a pull")
}
