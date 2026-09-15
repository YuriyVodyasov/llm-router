package integration

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/YuriyVodyasov/llm-router/internal/ingress"
	"github.com/YuriyVodyasov/llm-router/internal/membership"
	"github.com/YuriyVodyasov/llm-router/internal/mtls"
	"github.com/YuriyVodyasov/llm-router/internal/tunnelfb"
)

// TestLargeRequestBodyStreamsThroughTunnel drives a request body far larger
// than the ingress probe buffer (so it must be carried as StreamChunk
// frames, not the historical in-head body) and asserts the remote Ollama
// receives it byte-for-byte — the whole point of the streaming rework.
func TestLargeRequestBodyStreamsThroughTunnel(t *testing.T) {
	paths, err := mtls.GenerateDevCerts(t.TempDir())
	require.NoError(t, err)

	var received []byte

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		received, _ = io.ReadAll(r.Body)

		w.Header().Set("Content-Type", "application/x-ndjson")
		_, _ = w.Write([]byte("{\"done\":true}\n"))
	}))
	defer upstream.Close()

	egressAddr := startEgress(t, paths, upstream.URL)

	table := membership.New(membership.Config{SelfID: "node-a"})
	state := tunnelfb.NodeStateInfo{
		ID:       "node-b",
		Hostname: "gpu-box",
		Shared:   true,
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
	defer client.Close()

	// 4 MiB, deterministic: > 16x the 256 KiB probe buffer, so the body's
	// head can never hold it (and nothing may be cut off at the old
	// 16 MiB frame cap either — chunks are 32 KiB). The model name sits at
	// the start so the router sees it inside the probe buffer.
	large := []byte(`{"model":"llama3.2","prompt":"` + strings.Repeat("a", 4<<20) + `"}`)

	resp, postErr := http.Post(client.URL+"/api/generate", "application/json",
		bytes.NewReader(large))
	require.NoError(t, postErr)

	_, readErr := readAllAndClose(t, resp)
	require.NoError(t, readErr)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Equal(t, large, received, "streamed body must arrive at the remote Ollama byte-for-byte")
}

// TestRequestBodyOverMaxBodyDeclaredRejected: a request whose declared
// Content-Length exceeds -max-body gets an explicit 413 in the Ollama error
// envelope from the ingress, before any byte reaches the tunnel.
func TestRequestBodyOverMaxBodyDeclaredRejected(t *testing.T) {
	paths, err := mtls.GenerateDevCerts(t.TempDir())
	require.NoError(t, err)

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer upstream.Close()

	egressAddr := startEgress(t, paths, upstream.URL)

	table := membership.New(membership.Config{SelfID: "node-a"})
	state := tunnelfb.NodeStateInfo{
		ID:       "node-b",
		Hostname: "gpu-box",
		Shared:   true,
		Models:   []tunnelfb.ModelEntry{{Name: "llama3.2:latest", Size: 1}},
	}
	table.ApplyNodeState("node-b", egressAddr, state, 1, time.Now())

	handler, err := ingress.New(ingress.Config{
		CertFile:   paths.ClientCert,
		KeyFile:    paths.ClientKey,
		CAFile:     paths.CA,
		ServerName: "egress",
		MaxBody:    32 * 1024,
		Peers:      func() []membership.Peer { return table.Alive(time.Now()) },
	})
	require.NoError(t, err)

	client := httptest.NewServer(handler)
	defer client.Close()

	oversize := bytes.Repeat([]byte("a"), 128*1024)

	resp, postErr := http.Post(client.URL+"/api/generate", "application/json",
		bytes.NewReader(oversize))
	require.NoError(t, postErr)
	defer resp.Body.Close()

	assert.Equal(t, http.StatusRequestEntityTooLarge, resp.StatusCode)

	var payload struct {
		Error string `json:"error"`
	}

	require.NoError(t, json.NewDecoder(resp.Body).Decode(&payload))
	assert.Contains(t, payload.Error, "exceeds the maximum")
}

// TestRequestBodyAbortedMidStreamWhenOverCap: a chunked (length-unknown)
// request body that outgrows -max-body only *while streaming* is aborted at
// the first frame that crosses the cap. Nothing may drift to the remote
// unbounded; the client sees a 413 from the ingress.
func TestRequestBodyAbortedMidStreamWhenOverCap(t *testing.T) {
	paths, err := mtls.GenerateDevCerts(t.TempDir())
	require.NoError(t, err)

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer upstream.Close()

	egressAddr := startEgress(t, paths, upstream.URL)

	table := membership.New(membership.Config{SelfID: "node-a"})
	state := tunnelfb.NodeStateInfo{
		ID:       "node-b",
		Hostname: "gpu-box",
		Shared:   true,
		Models:   []tunnelfb.ModelEntry{{Name: "llama3.2:latest", Size: 1}},
	}
	table.ApplyNodeState("node-b", egressAddr, state, 1, time.Now())

	handler, err := ingress.New(ingress.Config{
		CertFile:   paths.ClientCert,
		KeyFile:    paths.ClientKey,
		CAFile:     paths.CA,
		ServerName: "egress",
		MaxBody:    32 * 1024,
		Peers:      func() []membership.Peer { return table.Alive(time.Now()) },
	})
	require.NoError(t, err)

	client := httptest.NewServer(handler)
	defer client.Close()

	// Chunked on purpose: no Content-Length, so the dispatch-time pre-check
	// cannot reject and the cap must be enforced by the streaming pump.
	pr, pw := io.Pipe()

	go func() {
		_, _ = pw.Write([]byte(`{"model":"llama3.2","prompt":"` +
			strings.Repeat("a", 256*1024) + `"}`))
		_ = pw.Close()
	}()

	req, reqErr := http.NewRequest(http.MethodPost, client.URL+"/api/generate", pr)
	require.NoError(t, reqErr)
	req.Header.Set("Content-Type", "application/json")

	resp, postErr := http.DefaultClient.Do(req)
	require.NoError(t, postErr)
	defer resp.Body.Close()

	assert.Equal(t, http.StatusRequestEntityTooLarge, resp.StatusCode)

	var payload struct {
		Error string `json:"error"`
	}

	require.NoError(t, json.NewDecoder(resp.Body).Decode(&payload))
	assert.Contains(t, payload.Error, "exceeds the maximum")
}
