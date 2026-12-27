package egress

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/YuriyVodyasov/llm-router/internal/framing"
	"github.com/YuriyVodyasov/llm-router/internal/gen/tunnel"
	"github.com/YuriyVodyasov/llm-router/internal/metrics"
	"github.com/YuriyVodyasov/llm-router/internal/mtls"
	"github.com/YuriyVodyasov/llm-router/internal/quicx"
	"github.com/YuriyVodyasov/llm-router/internal/tunnelfb"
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

// openRequestStream opens one tunnel stream and writes a single HTTP request
// frame on it, exactly as the ingress role does.
func openRequestStream(ctx context.Context, t *testing.T, conn *quic.Conn, id uint64, target string) *quic.Stream {
	t.Helper()

	stream, err := conn.OpenStreamSync(ctx)
	require.NoError(t, err)

	req := httptest.NewRequest(http.MethodPost, target, http.NoBody)
	frame := tunnelfb.BuildHTTPRequest(id, req, false)

	require.NoError(t, framing.WriteFrame(stream, frame))

	return stream
}

// TestOverloadedStreamsFastFailObserveDuration is the P2-B regression for the
// egress role.
//
// When every admission slot is taken, handleStream answers the overflow with a
// 503 before any upstream work happens. Before P2-B that fast path bumped
// RequestsTotal but never observed RequestDuration — the latency of exactly the
// rejections an operator cares about was missing from the histogram, and the
// code label was the bare literal "503" instead of the statusLabel() dictionary.
// The fast path must record both, under the same label as every other path.
func TestOverloadedStreamsFastFailObserveDuration(t *testing.T) {
	paths, err := mtls.GenerateDevCerts(t.TempDir())
	require.NoError(t, err)

	// A holding upstream: each in-flight request parks here until released, so
	// the admission semaphore stays saturated and never observes a duration.
	entered := make(chan struct{}, 2*saturatingInflight+1)
	release := make(chan struct{})

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		entered <- struct{}{}

		<-release

		w.WriteHeader(http.StatusOK)
	}))
	defer upstream.Close()

	defer close(release)

	cfg := Config{
		ListenAddr: "127.0.0.1:0",
		OllamaURL:  upstream.URL,
		CertFile:   paths.ServerCert,
		KeyFile:    paths.ServerKey,
		CAFile:     paths.CA,
	}

	srv, ln, err := Start(cfg)
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	go srv.Serve(ctx, ln)

	clientTLS, err := mtls.LoadMTLSConfig("client", paths.ClientCert, paths.ClientKey, paths.CA, "egress")
	require.NoError(t, err)

	conn, err := quicx.DialQUIC(ctx, ln.Addr().String(), clientTLS, quicx.QuicConfig(false, false))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.CloseWithError(0, "test") })

	// Fill every admission slot (capacity = 2*saturatingInflight).
	capacity := 2 * saturatingInflight
	held := make([]*quic.Stream, 0, capacity)

	for id := range uint64(capacity) {
		held = append(held, openRequestStream(ctx, t, conn, id+1, upstream.URL+"/api/generate"))
	}

	for range capacity {
		select {
		case <-entered:
		case <-time.After(8 * time.Second):
			t.Fatal("holding upstream did not receive every admitted request")
		}
	}

	durationBefore := scrapeMetric(t, "tunnel_request_duration_seconds_count", `role="egress"`)
	rejectedBefore := scrapeMetric(t, "tunnel_requests_total",
		`code="Service Unavailable"`, `method="POST"`, `role="egress"`)

	// One more stream must be rejected on the fast path.
	overflow := openRequestStream(ctx, t, conn, uint64(capacity)+1, upstream.URL+"/api/generate")

	require.NoError(t, overflow.SetReadDeadline(time.Now().Add(5*time.Second)))

	frame, err := framing.ReadFrame(overflow)
	require.NoError(t, err, "the fast path must answer with an error frame")

	msg := tunnelfb.ParseMessage(frame)
	require.Equal(t, tunnel.PayloadHttpResponse, msg.PayloadType(),
		"the fast path must answer with an HTTP response frame")

	assert.InDelta(t, 1.0, scrapeMetric(t, "tunnel_requests_total",
		`code="Service Unavailable"`, `method="POST"`, `role="egress"`)-rejectedBefore, 1e-9,
		"the overflow must count exactly one egress POST/Service Unavailable request")
	assert.InDelta(t, 1.0, scrapeMetric(t, "tunnel_request_duration_seconds_count", `role="egress"`)-durationBefore, 1e-9,
		"the overflow must observe exactly one egress duration; before P2-B it observed none")

	// The held streams are still parked upstream; releasing them lets the
	// cleanup close the server without waiting for a 10 s timeout.
	for _, stream := range held {
		_ = stream.Close()
	}
}
