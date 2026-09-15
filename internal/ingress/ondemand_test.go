package ingress

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/YuriyVodyasov/llm-router/internal/membership"
)

// newLazyOllama answers generate with 404 "not found" until its first
// /api/pull, then succeeds; pull handling can be slowed for single-flight
// tests.
func newLazyOllama(t *testing.T, pullDelay time.Duration) (*httptest.Server, *ollamaCounters) {
	t.Helper()

	counts := &ollamaCounters{}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/pull":
			counts.pulls.Add(1)
			counts.hasModel.Store(true)

			time.Sleep(pullDelay)

			w.Header().Set("Content-Type", "application/x-ndjson")
			_, _ = w.Write([]byte("{\"status\":\"success\"}\n"))

		case "/api/generate":
			counts.generates.Add(1)

			w.Header().Set("Content-Type", "application/json")

			if counts.hasModel.Load() {
				_, _ = w.Write([]byte("{\"response\":\"ok\",\"done\":true}"))

				return
			}

			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte("{\"error\":\"model \\\"llama3.2\\\" not found, try pulling it first\"}"))

		default:
			http.NotFound(w, r)
		}
	}))

	t.Cleanup(srv.Close)

	return srv, counts
}

// ollamaCounters aggregates scripted-upstream hit counts.
type ollamaCounters struct {
	pulls     atomic.Int64
	generates atomic.Int64
	hasModel  atomic.Bool
}

// TestProxyLocalAutoPullsMissingModel: a model-not-found at the local Ollama
// triggers one lazy pull and a single replay; the client sees the eventual
// success.
func TestProxyLocalAutoPullsMissingModel(t *testing.T) {
	upstream, counts := newLazyOllama(t, 0)

	srv := routerServer(t, upstream.URL, func() []membership.Peer { return nil })

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/api/generate", strings.NewReader(`{"model":"llama3.2"}`))
	req.RequestURI = "/api/generate"

	srv.handleHTTP(rec, req)

	require.Equal(t, http.StatusOK, rec.Code)
	assert.Contains(t, rec.Body.String(), "\"done\":true")
	assert.EqualValues(t, 1, counts.pulls.Load())
	assert.EqualValues(t, 2, counts.generates.Load(), "original attempt plus one replay")
}

// TestProxyLocalAutoPullSingleFlight: concurrent requests missing the same
// model must share one pull, not stampede the registry.
func TestProxyLocalAutoPullSingleFlight(t *testing.T) {
	upstream, counts := newLazyOllama(t, 150*time.Millisecond)

	srv := routerServer(t, upstream.URL, func() []membership.Peer { return nil })

	const clients = 3

	results := make(chan int, clients)

	for range clients {
		go func() {
			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodPost, "/api/generate", strings.NewReader(`{"model":"llama3.2"}`))
			req.RequestURI = "/api/generate"

			srv.handleHTTP(rec, req)

			results <- rec.Code
		}()
	}

	for range clients {
		select {
		case code := <-results:
			require.Equal(t, http.StatusOK, code)
		case <-time.After(5 * time.Second):
			t.Fatal("request did not complete")
		}
	}

	assert.EqualValues(t, 1, counts.pulls.Load(), "single-flight must collapse concurrent pulls")
}

// TestProxyLocalKeepsOriginalErrorWhenPullFails: if the on-demand pull does
// not fix the problem, the client still gets the upstream's original 404.
func TestProxyLocalKeepsOriginalErrorWhenPullFails(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")

		if r.URL.Path == "/api/pull" {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte("{\"error\":\"registry unreachable\"}"))

			return
		}

		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte("{\"error\":\"model \\\"nope\\\" not found, try pulling it first\"}"))
	}))
	defer upstream.Close()

	srv := routerServer(t, upstream.URL, func() []membership.Peer { return nil })

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/api/generate", strings.NewReader(`{"model":"nope"}`))
	req.RequestURI = "/api/generate"

	srv.handleHTTP(rec, req)

	require.Equal(t, http.StatusNotFound, rec.Code)
	assert.Contains(t, rec.Body.String(), "not found")
	assert.NotContains(t, rec.Body.String(), "registry unreachable")
}
