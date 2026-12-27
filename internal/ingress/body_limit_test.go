package ingress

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

	"github.com/YuriyVodyasov/llm-router/internal/membership"
	"github.com/YuriyVodyasov/llm-router/internal/mtls"
	"github.com/YuriyVodyasov/llm-router/internal/transport"
)

// TestHandleHTTPRejectsDeclaredOversizedBody: a request whose declared
// Content-Length exceeds the -max-body cap must get an explicit 413 in the
// Ollama error envelope before any byte is consumed.
func TestHandleHTTPRejectsDeclaredOversizedBody(t *testing.T) {
	upstream := fakeOllama(t, "{}")
	defer upstream.Close()

	srv := routerServer(t, upstream.URL, func() []membership.Peer { return nil })
	srv.maxBody = 4096

	oversize := bytes.Repeat([]byte("a"), 8192)

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/api/generate", bytes.NewReader(oversize))
	req.RequestURI = "/api/generate"

	srv.handleHTTP(rec, req)

	require.Equal(t, http.StatusRequestEntityTooLarge, rec.Code)

	var errBody struct {
		Error string `json:"error"`
	}

	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &errBody))
	require.Contains(t, errBody.Error, "exceeds the maximum")
}

// chunkedBody is an io.Reader that yields its payload in fixed-size chunks,
// mimicking a large body that arrives over TCP in several segments instead of
// a single Read. A bytes.Reader (used by the declared-length tests above)
// serves everything in one Read and so never exercises the multi-read path
// that prefix/streaming reads are built on.
type chunkedBody struct {
	data []byte
	per  int
	off  int
}

func (c *chunkedBody) Read(p []byte) (int, error) {
	if c.off >= len(c.data) {
		return 0, io.EOF
	}

	n := copy(p, c.data[c.off:])

	n = min(n, c.per)

	c.off += n

	return n, nil
}

// TestHandleHTTPStreamsLargeBodyToLocalUpstream: a body larger than the probe
// buffer (so it cannot be fully buffered for routing) is still forwarded to
// the local Ollama byte-for-byte; the length cap no longer depends on
// framing.MaxMessageSize.
func TestHandleHTTPStreamsLargeBodyToLocalUpstream(t *testing.T) {
	var received []byte

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		received, _ = io.ReadAll(r.Body)

		w.WriteHeader(http.StatusOK)
	}))
	defer upstream.Close()

	srv := routerServer(t, upstream.URL, func() []membership.Peer { return nil })

	large := bytes.Repeat([]byte("a"), probeCap+64*1024)

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/api/generate", bytes.NewReader(large))
	req.RequestURI = "/api/generate"

	srv.handleHTTP(rec, req)

	require.Equal(t, http.StatusOK, rec.Code)
	require.Equal(t, large, received, "streamed body must arrive byte-for-byte")
}

// TestReadBodyPrefixCapsAtProbeCap: a body that outgrows the probe buffer is
// cut to probeCap bytes for routing; the caller switches to streaming and the
// remainder stays in r.Body.
func TestReadBodyPrefixCapsAtProbeCap(t *testing.T) {
	srv := routerServer(t, "", func() []membership.Peer { return nil })

	large := bytes.Repeat([]byte("a"), probeCap+1000)

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/api/generate",
		io.NopCloser(&chunkedBody{data: large, per: 32 * 1024}))
	req.RequestURI = "/api/generate"

	buf := make([]byte, probeCap)
	got, complete, ok := srv.readBodyPrefix(rec, req, buf)

	require.True(t, ok, "a large body must not be rejected by prefix reads")
	require.False(t, complete, "the body did not end inside the probe buffer")
	require.Len(t, got, probeCap)
	require.Equal(t, large[:probeCap], got)
}

// TestReadBodyPrefixReturnsSmallBodyFully: a body smaller than the probe
// buffer is returned whole and marked complete.
func TestReadBodyPrefixReturnsSmallBodyFully(t *testing.T) {
	srv := routerServer(t, "", func() []membership.Peer { return nil })

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/api/generate", strings.NewReader(`{"model":"m"}`))
	req.RequestURI = "/api/generate"

	buf := make([]byte, probeCap)
	got, complete, ok := srv.readBodyPrefix(rec, req, buf)

	require.True(t, ok)
	require.True(t, complete)
	require.JSONEq(t, `{"model":"m"}`, string(got))
}

// TestReadBodyPrefixEmptyBody: GET/NoBody is a valid zero-length body.
func TestReadBodyPrefixEmptyBody(t *testing.T) {
	srv := routerServer(t, "", func() []membership.Peer { return nil })

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/tags", http.NoBody)
	req.RequestURI = "/api/tags"

	buf := make([]byte, probeCap)
	got, complete, ok := srv.readBodyPrefix(rec, req, buf)

	require.True(t, ok, "empty body must be accepted")
	require.True(t, complete)
	require.Empty(t, got)
}

// TestProxyLocalHeadersTimeoutFailsFast: a local Ollama that accepts the
// connection but never sends response headers must produce a 502 promptly
// instead of holding the request forever; streaming bodies stay unbounded.
func TestProxyLocalHeadersTimeoutFailsFast(t *testing.T) {
	release := make(chan struct{})

	upstream := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, _ *http.Request) {
		<-release // headers never come until we let go
	}))
	defer upstream.Close()
	defer close(release)

	srv := routerServer(t, upstream.URL, func() []membership.Peer { return nil })
	srv.client = &http.Client{ // production shape: no overall timeout, bounded headers
		Transport: &http.Transport{ResponseHeaderTimeout: 30 * time.Millisecond},
	}

	rec := httptest.NewRecorder()

	req := httptest.NewRequest(http.MethodPost, "/api/generate", strings.NewReader(`{"model":"m"}`))
	req.RequestURI = "/api/generate"

	done := make(chan struct{})
	go func() {
		defer close(done)

		srv.handleHTTP(rec, req)
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("handleHTTP did not return after the header timeout")
	}

	require.Equal(t, http.StatusBadGateway, rec.Code)
	require.Contains(t, rec.Body.String(), "unreachable")
}

// TestNewServerClientHasHeaderTimeout locks the wiring of the production
// client: overall timeout stays zero for endless streams, header wait is
// bounded.
func TestNewServerClientHasHeaderTimeout(t *testing.T) {
	paths, err := mtls.GenerateDevCerts(t.TempDir())
	require.NoError(t, err)

	cfg := Config{
		HTTPListen: "127.0.0.1:0",
		EgressAddr: "127.0.0.1:1",
		CertFile:   paths.ClientCert,
		KeyFile:    paths.ClientKey,
		CAFile:     paths.CA,
		ServerName: "egress",
	}

	srv, _, err := newServer(cfg)
	require.NoError(t, err)

	tr, ok := srv.client.Transport.(*http.Transport)
	require.True(t, ok, "client must use an owned Transport")

	assert.Zero(t, srv.client.Timeout)
	require.Equal(t, transport.UpstreamHeaderTimeout, tr.ResponseHeaderTimeout)
}
