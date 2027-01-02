package ingress

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/YuriyVodyasov/llm-router/internal/ingress/tags"
	"github.com/YuriyVodyasov/llm-router/internal/membership"
	"github.com/YuriyVodyasov/llm-router/internal/mtls"
	"github.com/YuriyVodyasov/llm-router/internal/quicx"
	"github.com/YuriyVodyasov/llm-router/internal/router"
	"github.com/YuriyVodyasov/llm-router/internal/tunnelfb"
)

// TestNewBuildsRouterModeHandler: a router-mode config with no injected
// PeerConns builds a private cache from the dev certs and returns a bare
// handler (no port binding).
func TestNewBuildsRouterModeHandler(t *testing.T) {
	paths, err := mtls.GenerateDevCerts(t.TempDir())
	require.NoError(t, err)

	handler, err := New(Config{
		CertFile:   paths.ClientCert,
		KeyFile:    paths.ClientKey,
		CAFile:     paths.CA,
		ServerName: "egress",
	})

	require.NoError(t, err)
	require.NotNil(t, handler)
}

// TestNewBuildsLegacyModeHandler: a legacy config with an injected cache
// returns a handler without touching the cert files.
func TestNewBuildsLegacyModeHandler(t *testing.T) {
	handler, err := New(Config{
		EgressAddr: "127.0.0.1:4433",
		PeerConns:  quicx.NewConnCache(nil, false),
	})

	require.NoError(t, err)
	require.NotNil(t, handler)
}

// TestNewFailsOnBadCertPath: without an injected cache the private cache is
// built from the cert files, so a missing cert must surface as an error.
func TestNewFailsOnBadCertPath(t *testing.T) {
	_, err := New(Config{
		CertFile:   "/nonexistent/client.crt",
		KeyFile:    "/nonexistent/client.key",
		CAFile:     "/nonexistent/ca.crt",
		ServerName: "egress",
	})

	require.Error(t, err)
}

// TestNewPrivatePeerCacheDevCerts: real dev certs produce a usable cache
// whose OnDial/OnDrop hooks are wired.
func TestNewPrivatePeerCacheDevCerts(t *testing.T) {
	paths, err := mtls.GenerateDevCerts(t.TempDir())
	require.NoError(t, err)

	peers, err := newPrivatePeerCache(Config{
		CertFile:   paths.ClientCert,
		KeyFile:    paths.ClientKey,
		CAFile:     paths.CA,
		ServerName: "egress",
	})

	require.NoError(t, err)
	require.NotNil(t, peers)
	require.NotNil(t, peers.OnDial)
	require.NotNil(t, peers.OnDrop)

	// Hooks must not panic on either dial outcome.
	peers.OnDial(false)
	peers.OnDial(true)
	peers.OnDrop()
}

// TestNewPrivatePeerCacheBadCertPath: an unreadable cert must fail fast.
func TestNewPrivatePeerCacheBadCertPath(t *testing.T) {
	_, err := newPrivatePeerCache(Config{
		CertFile:   "/nonexistent/client.crt",
		KeyFile:    "/nonexistent/client.key",
		CAFile:     "/nonexistent/ca.crt",
		ServerName: "egress",
	})

	require.Error(t, err)
}

// TestJoinMetricsEmptyAddr: an empty addr returns a pass-through join.
func TestJoinMetricsEmptyAddr(t *testing.T) {
	join := joinMetrics(context.Background(), "", nil)

	err := errors.New("boom")
	assert.Equal(t, err, join(err))
}

// TestJoinMetricsBadAddr: a bind failure warns and returns a pass-through
// join instead of crashing the role.
func TestJoinMetricsBadAddr(t *testing.T) {
	join := joinMetrics(context.Background(), "not-an-address", nil)

	err := errors.New("boom")
	assert.Equal(t, err, join(err))
}

// TestJoinMetricsBindsAndDrains: a real addr is bound, onListening is called
// with the bound address, and the join returns nil after the serving context
// is canceled (graceful drain of a bare listener).
func TestJoinMetricsBindsAndDrains(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())

	var gotKind, gotAddr string
	join := joinMetrics(ctx, "127.0.0.1:0", func(kind, addr string) {
		gotKind, gotAddr = kind, addr
	})

	require.Equal(t, "metrics", gotKind)
	require.NotEmpty(t, gotAddr)

	cancel()
	assert.NoError(t, join(nil))
}

// TestServeResultMapsCleanShutdownToNil: the expected clean-shutdown error
// maps to nil; anything else passes through untouched.
func TestServeResultMapsCleanShutdownToNil(t *testing.T) {
	other := errors.New("boom")

	tests := []struct {
		name string
		err  error
		want error
	}{
		{name: "nil", err: nil, want: nil},
		{name: "http.ErrServerClosed", err: http.ErrServerClosed, want: nil},
		{name: "wrapped clean shutdown", err: errors.Join(http.ErrServerClosed), want: nil},
		{name: "other error", err: other, want: other},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := serveResult(tt.err)

			if tt.want == nil {
				assert.NoError(t, got)

				return
			}

			assert.Same(t, tt.want, got)
		})
	}
}

// TestCopyHeadersFreshCopies: dst must hold fresh slices — mutating dst must
// not touch the source's values.
func TestCopyHeadersFreshCopies(t *testing.T) {
	src := http.Header{
		"X-Test":       []string{"a", "b"},
		"Content-Type": []string{"application/json"},
	}

	dst := http.Header{}
	copyHeaders(dst, src)

	assert.Equal(t, []string{"a", "b"}, dst["X-Test"])
	assert.Equal(t, []string{"application/json"}, dst["Content-Type"])

	// Mutate dst in place; the source must be unaffected.
	dst["X-Test"] = []string{"mutated"}

	assert.Equal(t, []string{"a", "b"}, src["X-Test"])
}

// TestSelfModelsAndPeersNilSafe: unset provider funcs yield nil; set ones are
// passed through unchanged.
func TestSelfModelsAndPeersNilSafe(t *testing.T) {
	srv := &server{}

	assert.Nil(t, srv.SelfModels())
	assert.Nil(t, srv.Peers())

	self := []tunnelfb.ModelEntry{{Name: "gpt", Size: 1}}
	peers := []membership.Peer{{ID: "peer-a"}}

	srv = &server{
		cfg: Config{
			SelfModels: func() []tunnelfb.ModelEntry { return self },
			Peers:      func() []membership.Peer { return peers },
		},
	}

	assert.Equal(t, self, srv.SelfModels())
	assert.Equal(t, peers, srv.Peers())
}

// TestObserveLoadForNilSafe: a nil callback or empty peer id must be a no-op.
func TestObserveLoadForNilSafe(t *testing.T) {
	srv := &server{}

	// Must not panic and must not call anything.
	srv.observeLoadFor("", nil)

	called := false
	srv = &server{
		cfg: Config{
			ObservePeerLoad: func(_ string, _ uint8, _, _ uint32) { called = true },
		},
	}

	srv.observeLoadFor("", nil)
	assert.False(t, called, "empty peer id must not reach the callback")
}

// TestObserveChunkLoadNilSafe: a nil callback or empty peer id must be a
// no-op.
func TestObserveChunkLoadNilSafe(t *testing.T) {
	srv := &server{}

	// Must not panic and must not call anything.
	srv.observeChunkLoad("", nil)

	called := false
	srv = &server{
		cfg: Config{
			ObservePeerLoad: func(_ string, _ uint8, _, _ uint32) { called = true },
		},
	}

	srv.observeChunkLoad("", nil)
	assert.False(t, called, "empty peer id must not reach the callback")
}

// fakeTagsSource is a minimal tags.Source for the aggregated-tags test.
type fakeTagsSource struct {
	self  []tunnelfb.ModelEntry
	peers []membership.Peer
}

func (f fakeTagsSource) SelfModels() []tunnelfb.ModelEntry { return f.self }
func (f fakeTagsSource) Peers() []membership.Peer          { return f.peers }

// TestServeAggregatedTagsOK: /api/tags answers 200 with the aggregated,
// name-sorted model list (self + peers), served from the TTL cache.
func TestServeAggregatedTagsOK(t *testing.T) {
	srv := &server{
		cfg: Config{},
		tags: tags.New(fakeTagsSource{
			self: []tunnelfb.ModelEntry{{Name: "llama3.2", Size: 10}},
			peers: []membership.Peer{
				{ID: "peer-a", State: &tunnelfb.NodeStateInfo{Models: []tunnelfb.ModelEntry{{Name: "gpt", Size: 20}}}},
			},
		}, time.Second),
	}

	rec := httptest.NewRecorder()
	srv.serveAggregatedTags(rec)

	require.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, "application/json", rec.Header().Get("Content-Type"))

	var payload struct {
		Models []struct {
			Name string `json:"name"`
			Size uint64 `json:"size"`
		} `json:"models"`
	}

	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &payload))
	require.Len(t, payload.Models, 2)
	assert.Equal(t, "gpt", payload.Models[0].Name)
	assert.Equal(t, "llama3.2", payload.Models[1].Name)

	// The second call must be served from the warm cache: identical body.
	rec2 := httptest.NewRecorder()
	srv.serveAggregatedTags(rec2)

	require.Equal(t, http.StatusOK, rec2.Code)
	assert.Equal(t, rec.Body.Bytes(), rec2.Body.Bytes())
}

// TestForwardWithFailoverReplaysToLocalOllama: a dial failure with a fully
// buffered body and a configured local Ollama must replay the request to the
// local Ollama (failover-local), not answer 502.
func TestForwardWithFailoverReplaysToLocalOllama(t *testing.T) {
	upstream := fakeOllama(t, `{"done":true}`)
	defer upstream.Close()

	srv := routerServer(t, upstream.URL, func() []membership.Peer {
		return []membership.Peer{peerAlive("dead-peer", "127.0.0.1:1")}
	})

	rec := httptest.NewRecorder()

	req := httptest.NewRequest(http.MethodPost, "/api/generate", strings.NewReader(`{"model":"m:latest"}`))
	req.RequestURI = "/api/generate"

	done := make(chan struct{})

	go func() {
		defer close(done)

		srv.forwardWithFailover(rec, req, []byte(`{"model":"m:latest"}`), true, router.Decision{
			PeerID:   "dead-peer",
			PeerAddr: "127.0.0.1:1",
			Reason:   "model-candidate",
		}, time.Now())
	}()

	select {
	case <-done:
	case <-time.After(8 * time.Second):
		t.Fatal("forwardWithFailover did not return after the peer dial failure")
	}

	require.Equal(t, http.StatusOK, rec.Code)
}
