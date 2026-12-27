package ingress

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/YuriyVodyasov/llm-router/internal/ingress/tags"
	"github.com/YuriyVodyasov/llm-router/internal/membership"
	"github.com/YuriyVodyasov/llm-router/internal/quicx"
	"github.com/YuriyVodyasov/llm-router/internal/tunnelfb"
)

// fakeOllama answers every request with a streamed NDJSON body and records
// the last seen path.
func fakeOllama(t *testing.T, body string) *httptest.Server {
	t.Helper()

	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/x-ndjson")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(body))
	}))
}

func routerServer(t *testing.T, ollamaURL string, peers func() []membership.Peer) *server {
	t.Helper()

	// Mirror newServer: parse the configured URL once so the request builder
	// only ever reads a non-nil localBase.
	var localBase *url.URL
	if ollamaURL != "" {
		parsed, err := url.Parse(ollamaURL)
		require.NoError(t, err, "parse local Ollama URL")

		localBase = parsed
	}

	srv := &server{
		cfg: Config{
			LocalOllamaURL: ollamaURL,
			SelfModels:     func() []tunnelfb.ModelEntry { return nil },
			Peers:          peers,
		},
		localBase:   localBase,
		pullFlights: make(map[string]*pullFlight),
		peers:       quicx.NewConnCache(nil, false),
		client:      &http.Client{Timeout: 5 * time.Second},
		maxBody:     MaxBodyDefault,
	}
	srv.tags = tags.New(srv, tags.DefaultTTL)

	return srv
}

func TestProxyLocalStreamsAndCopiesHeaders(t *testing.T) {
	upstream := fakeOllama(t, "{\"done\":false}\n{\"done\":true}\n")
	defer upstream.Close()

	srv := routerServer(t, upstream.URL, nil)

	rec := httptest.NewRecorder()

	req := httptest.NewRequest(http.MethodPost,
		"/api/generate?keep_alive=5m", strings.NewReader(`{"model":"llama3.2","prompt":"hi"}`))
	req.RequestURI = "/api/generate?keep_alive=5m"

	start := time.Now()
	srv.proxyLocalAttempt(rec, req, []byte(`{"model":"llama3.2","prompt":"hi"}`), true, start, true)

	res := rec.Result()

	assert.Equal(t, http.StatusOK, res.StatusCode)
	assert.Equal(t, "application/x-ndjson", res.Header.Get("Content-Type"))
	assert.Contains(t, rec.Body.String(), "\"done\":true")
}

func TestRouterModeRoutesModellessRequestsLocally(t *testing.T) {
	var hitPath string

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hitPath = r.URL.Path

		w.WriteHeader(http.StatusOK)
	}))
	defer upstream.Close()

	srv := routerServer(t, upstream.URL, func() []membership.Peer {
		return []membership.Peer{peerAlive("remote", "10.0.0.9:4433")}
	})

	rec := httptest.NewRecorder()

	req := httptest.NewRequest(http.MethodGet, "/api/version", http.NoBody)
	req.RequestURI = "/api/version"

	srv.handleHTTP(rec, req)

	assert.Equal(t, http.StatusOK, rec.Result().StatusCode)
	assert.Equal(t, "/api/version", hitPath, "model-less endpoints must go to local Ollama")

	// /api/tags is aggregated by the router itself — upstream stays silent.
	hitPath = ""

	rec = httptest.NewRecorder()

	req = httptest.NewRequest(http.MethodGet, "/api/tags", http.NoBody)
	req.RequestURI = "/api/tags"

	srv.handleHTTP(rec, req)

	res := rec.Result()

	require.Equal(t, http.StatusOK, res.StatusCode)
	assert.Empty(t, hitPath, "/api/tags must not reach local Ollama")
	assert.Contains(t, rec.Body.String(), `"models"`)
}

func busyPeer(id string) membership.Peer {
	state := tunnelfb.NodeStateInfo{ID: id, Hostname: id, Shared: true, UserOccupied: true}

	return membership.Peer{ID: id, Addr: id + ":4433", LastSeen: time.Now(), State: &state}
}

func peerAlive(id, addr string) membership.Peer {
	state := tunnelfb.NodeStateInfo{ID: id, Hostname: id, Shared: true, Models: []tunnelfb.ModelEntry{{Name: "m:latest"}}}

	return membership.Peer{ID: id, Addr: addr, LastSeen: time.Now(), State: &state}
}

func TestHandleHTTPRejectsWhenAllPeersBusy(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, _ *http.Request) {
		t.Error("local ollama must not be called when the router rejects")
	}))
	defer upstream.Close()

	srv := routerServer(t, upstream.URL, func() []membership.Peer {
		return []membership.Peer{busyPeer("busy-1")}
	})

	rec := httptest.NewRecorder()

	body := `{"model":"m","prompt":"x"}`

	req := httptest.NewRequest(http.MethodPost, "/api/generate", strings.NewReader(body))
	req.RequestURI = "/api/generate"

	srv.handleHTTP(rec, req)

	res := rec.Result()

	assert.Equal(t, http.StatusServiceUnavailable, res.StatusCode)

	var payload struct {
		Error string `json:"error"`
	}

	require.NoError(t, json.NewDecoder(res.Body).Decode(&payload))
	assert.NotEmpty(t, payload.Error, "must answer in Ollama error format")
}

func TestFailoverToLocalWhenPeerUnreachable(t *testing.T) {
	upstream := fakeOllama(t, "{\"ok\":true}\n")
	defer upstream.Close()

	// Port 1 refuses connections instantly — the remote attempt fails fast.
	srv := routerServer(t, upstream.URL, func() []membership.Peer {
		return []membership.Peer{peerAlive("dead", "127.0.0.1:1")}
	})

	rec := httptest.NewRecorder()

	body := `{"model":"m","prompt":"x"}`

	req := httptest.NewRequest(http.MethodPost, "/api/generate", strings.NewReader(body))
	req.RequestURI = "/api/generate"

	done := make(chan struct{})

	go func() {
		srv.handleHTTP(rec, req)
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(8 * time.Second):
		t.Fatal("failover must not hang")
	}

	res := rec.Result()

	assert.Equal(t, http.StatusOK, res.StatusCode, "request must land on local Ollama")
	assert.Contains(t, rec.Body.String(), "\"ok\":true")
}

func TestLegacyModeAlwaysForwardsToFixedEgress(t *testing.T) {
	srv := &server{
		cfg:     Config{EgressAddr: "127.0.0.1:1"}, // refused instantly
		peers:   quicx.NewConnCache(nil, false),
		client:  &http.Client{Timeout: 2 * time.Second},
		maxBody: MaxBodyDefault,
	}

	rec := httptest.NewRecorder()

	body := `{"model":"m","prompt":"x"}`

	req := httptest.NewRequest(http.MethodPost, "/api/generate", strings.NewReader(body))
	req.RequestURI = "/api/generate"

	srv.handleHTTP(rec, req)

	res := rec.Result()

	assert.Equal(t, http.StatusBadGateway, res.StatusCode)

	var payload struct {
		Error string `json:"error"`
	}

	require.NoError(t, json.NewDecoder(res.Body).Decode(&payload))
	assert.Contains(t, payload.Error, "peer unreachable")
}
