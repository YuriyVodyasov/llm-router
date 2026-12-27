package ingress

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/YuriyVodyasov/llm-router/internal/membership"
	"github.com/YuriyVodyasov/llm-router/internal/metrics"
	"github.com/YuriyVodyasov/llm-router/internal/router"
)

// TestStatusLabelIsTheSingleDictionary is the P2-A regression.
//
// Before P2-A the ingress/egress error paths recorded the metric code label as
// the bare literal "502", while every other path (success, finish, the egress
// response head) used metrics.StatusLabel(). That meant one HTTP 502 produced two
// RequestsTotal series — status="502" and status="Bad Gateway" — splitting the
// counter and doubling its cardinality. metrics.StatusLabel() is the single owner of
// the code→label mapping; this test pins it and asserts it never emits the
// bare literal for a real status, so every path records the same label value.
func TestStatusLabelIsTheSingleDictionary(t *testing.T) {
	require.NotEqual(t, "502", metrics.StatusLabel(http.StatusBadGateway),
		"the 502 code must map to the metrics.StatusLabel string, never the bare literal")

	assert.Equal(t, "OK", metrics.StatusLabel(http.StatusOK))
	assert.Equal(t, "Not Found", metrics.StatusLabel(http.StatusNotFound))
	assert.Equal(t, "Bad Gateway", metrics.StatusLabel(http.StatusBadGateway))
	assert.Equal(t, "Request Entity Too Large", metrics.StatusLabel(http.StatusRequestEntityTooLarge))
	assert.Equal(t, "Internal Server Error", metrics.StatusLabel(http.StatusInternalServerError))
}

// TestFailoverCounts502UnderStatusLabel is the P2-A end-to-end regression for the
// failover path: a peer dial failure must record RequestsTotal under the single
// metrics.StatusLabel() mapping ("Bad Gateway"), never the bare literal "502". This pins
// the invariant that no error path records the literal as the code label.
func TestFailoverCounts502UnderStatusLabel(t *testing.T) {
	// A dead peer address forces forwardWithFailover onto the dial-error branch
	// (the literal-label path), not the finishRequest (metrics.StatusLabel) path.
	srv := routerServer(t, "", func() []membership.Peer {
		return []membership.Peer{peerAlive("dead-peer", "127.0.0.1:1")}
	})
	srv.cfg.SelfID = func() string { return "ingress-1" }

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
	case <-time.After(2 * time.Second):
		t.Fatal("forwardWithFailover did not return after the peer dial timeout")
	}

	require.Equal(t, http.StatusBadGateway, rec.Code)

	// Scrape the metrics and assert the RequestsTotal counter carries no code
	// series labeled with the bare literal "502". Every 502 must live under the
	// single metrics.StatusLabel() mapping "Bad Gateway".
	scrape := httptest.NewRecorder()
	metrics.Handler().ServeHTTP(scrape, httptest.NewRequest(http.MethodGet, "/metrics", http.NoBody))

	body := scrape.Body.String()
	require.NotEmpty(t, body, "expected the metrics scrape to return a body")

	var sawBadGateway bool

	for _, line := range strings.FieldsFunc(body, func(r rune) bool { return r == '\n' }) {
		if !strings.Contains(line, `tunnel_requests_total{`) || !strings.Contains(line, "code=") {
			continue
		}

		assert.NotContains(t, line, `code="502"`, "no RequestsTotal series may carry the bare \"502\" label")

		if strings.Contains(line, `code="Bad Gateway"`) && strings.Contains(line, `method="POST"`) {
			sawBadGateway = true
		}
	}

	assert.True(t, sawBadGateway, "the failover 502 must count under code=\"Bad Gateway\"")
}
