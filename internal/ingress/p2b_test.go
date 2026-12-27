package ingress

import (
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/YuriyVodyasov/llm-router/internal/membership"
	"github.com/YuriyVodyasov/llm-router/internal/metrics"
	"github.com/YuriyVodyasov/llm-router/internal/router"
)

// scrapeMetric returns the value of the single exposition series named name
// whose line contains every one of labels, or 0 when the series does not exist
// yet (promauto registers series lazily on first use). It fails when more than
// one line matches, so a label typo cannot silently read zero.
func scrapeMetric(t *testing.T, name string, labels ...string) float64 {
	t.Helper()

	scrape := httptest.NewRecorder()
	metrics.Handler().ServeHTTP(scrape, httptest.NewRequest(http.MethodGet, "/metrics", http.NoBody))

	body := scrape.Body.String()
	require.NotEmpty(t, body, "expected the metrics scrape to return a body")

	var (
		found int
		value float64
	)

	for line := range strings.SplitSeq(body, "\n") {
		if !strings.HasPrefix(line, name+"{") && !strings.HasPrefix(line, name+" ") {
			continue
		}

		matched := true

		for _, label := range labels {
			if !strings.Contains(line, label) {
				matched = false

				break
			}
		}

		if !matched {
			continue
		}

		sep := strings.LastIndex(line, " ")
		require.Positive(t, sep, "unexpected exposition line %q", line)

		parsed, err := strconv.ParseFloat(line[sep+1:], 64)
		require.NoError(t, err, "unparsable exposition line %q", line)

		found++
		value = parsed
	}

	require.LessOrEqual(t, found, 1, "expected at most one %s series for %v", name, labels)

	return value
}

// deadPeerServer is a router-mode ingress whose only peer refuses connections
// on 127.0.0.1:1 and whose local Ollama is unset, so every
// forwardWithFailover error path ends in a 502 instead of a local failover.
func deadPeerServer(t *testing.T) *server {
	t.Helper()

	srv := routerServer(t, "", func() []membership.Peer {
		return []membership.Peer{peerAlive("dead-peer", "127.0.0.1:1")}
	})
	srv.cfg.SelfID = func() string { return "ingress-1" }

	return srv
}

// TestIngressErrorPathsObserveDuration is the P2-B regression for the ingress
// role.
//
// Before P2-B the forwardWithFailover and respondStreamFailure error paths
// bumped RequestsTotal but never observed RequestDuration, so the duration
// histogram systematically under-counted the very fast 502s: the counters said
// "a request failed" while the histogram had no sample for it. Downgraded
// alerting on p99/error-share followed. Every error path must now go through
// finishRequest, which owns both observations.
func TestIngressErrorPathsObserveDuration(t *testing.T) {
	request := func() *http.Request {
		req := httptest.NewRequest(http.MethodPost, "/api/generate", strings.NewReader(`{"model":"m:latest","prompt":"x"}`))
		req.RequestURI = "/api/generate"

		return req
	}

	cases := []struct {
		name string
		// drive runs one request that must end on a 502 error path and returns
		// once the handler has returned (so both observations have happened).
		drive func(t *testing.T, srv *server) *httptest.ResponseRecorder
	}{
		{
			name: "unreachable peer and no local ollama",
			drive: func(t *testing.T, srv *server) *httptest.ResponseRecorder {
				t.Helper()

				rec := httptest.NewRecorder()
				req := request()

				done := make(chan struct{})

				go func() {
					defer close(done)

					srv.handleHTTP(rec, req)
				}()

				select {
				case <-done:
				case <-time.After(8 * time.Second):
					t.Fatal("handleHTTP did not return after the peer dial failure")
				}

				return rec
			},
		},
		{
			name: "streamed body has nothing to replay",
			drive: func(t *testing.T, srv *server) *httptest.ResponseRecorder {
				t.Helper()

				rec := httptest.NewRecorder()
				req := request()

				done := make(chan struct{})

				go func() {
					defer close(done)

					// bodyComplete=false: the body was streamed to the peer, so a
					// dial failure cannot replay it — the failover window is shut.
					srv.forwardWithFailover(rec, req, []byte(`{"model":"m:latest"}`), false, router.Decision{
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

				return rec
			},
		},
		{
			name: "peer lost the request mid-stream",
			drive: func(t *testing.T, srv *server) *httptest.ResponseRecorder {
				t.Helper()

				rec := httptest.NewRecorder()
				req := request()

				// A pump that already forwarded body bytes makes the exchange
				// non-replayable: the stream failure has to answer 502.
				pump := &bodyPump{}
				pump.sent.Store(4096)

				result := srv.respondStreamFailure(rec, req, time.Now(), pump, false, "dead-peer")
				assert.True(t, result.done, "a lost non-replayable exchange must be final")
				assert.False(t, result.replayable, "a lost non-replayable exchange must not retry")

				return rec
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			requestsBefore := scrapeMetric(t, "tunnel_requests_total",
				`code="Bad Gateway"`, `method="POST"`, `role="ingress"`)
			durationBefore := scrapeMetric(t, "tunnel_request_duration_seconds_count", `role="ingress"`)

			rec := tc.drive(t, deadPeerServer(t))

			require.Equal(t, http.StatusBadGateway, rec.Code)

			durationAfter := scrapeMetric(t, "tunnel_request_duration_seconds_count", `role="ingress"`)

			assert.InDelta(t, 1.0, scrapeMetric(t, "tunnel_requests_total",
				`code="Bad Gateway"`, `method="POST"`, `role="ingress"`)-requestsBefore, 1e-9,
				"the error path must count exactly one ingress POST/Bad Gateway request")
			assert.InDelta(t, 1.0, durationAfter-durationBefore, 1e-9,
				"the error path must observe exactly one ingress duration; before P2-B it observed none")
		})
	}
}
