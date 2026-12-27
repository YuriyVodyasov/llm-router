package integration

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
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

// rawReply serves reply(method) verbatim on a hijacked connection. A normal Go
// handler cannot produce what this test needs: a Content-Length that disagrees
// with the bytes that follow (an Ollama dying mid-generation), a chunked body
// without its terminator, or hop-by-hop fields a Go server would replace with
// its own.
func rawReply(t *testing.T, reply func(method string) string) *httptest.Server {
	t.Helper()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Consume the request first: closing the connection while the egress
		// is still sending its body would surface as a write error there, not
		// as the truncation under test.
		_, _ = io.Copy(io.Discard, r.Body)

		conn, buf, hijackErr := http.NewResponseController(w).Hijack()
		if hijackErr != nil {
			return
		}

		defer conn.Close()

		_, _ = buf.WriteString(reply(r.Method))
		_ = buf.Flush()
	}))
	t.Cleanup(srv.Close)

	return srv
}

// ingressToPeer wires a router-mode ingress to a single peer backed by
// upstreamURL, the way cluster_test.go does, and returns the client address.
func ingressToPeer(t *testing.T, paths *mtls.DevCertPaths, upstreamURL string) string {
	t.Helper()

	egressAddr := startEgress(t, paths, upstreamURL)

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
	t.Cleanup(client.Close)

	return client.URL
}

// TestTunnelTruncationIsNotDressedAsAFullResponse is the P2-G regression for
// the tunnel path.
//
// Every relayed body is opaque to the ingress: the peer can die mid-generation.
// Before the fix a stream that ended without the peer's final chunk was
// indistinguishable from a finished one — net/http completed the framing (a
// terminating chunk) and the client read a generation cut in the middle as a
// whole answer. The node also relayed connection-specific headers (Keep-Alive,
// Proxy-Authenticate, fields named by Connection), although RFC 9110 §7.6.1
// keeps them on one hop.
func TestTunnelTruncationIsNotDressedAsAFullResponse(t *testing.T) {
	paths, err := mtls.GenerateDevCerts(t.TempDir())
	require.NoError(t, err)

	// chunked encodes body as one chunk and closes without the terminating
	// chunk when complete is false: a streaming response cut in the middle.
	chunked := func(body string, complete bool) string {
		reply := "HTTP/1.1 200 OK\r\n" +
			"Content-Type: application/x-ndjson\r\n" +
			"Transfer-Encoding: chunked\r\n" +
			"X-Upstream-Tag: end-to-end\r\n" +
			"\r\n" +
			strconv.FormatInt(int64(len(body)), 16) + "\r\n" + body + "\r\n"

		if complete {
			reply += "0\r\n\r\n"
		}

		return reply
	}

	cases := []struct {
		name        string
		reply       func(method string) string
		wantBody    string
		wantLen     string
		wantChunked bool
		wantCut     bool
	}{
		{
			name: "peer dies mid-body with a declared length",
			reply: func(_ string) string {
				return "HTTP/1.1 200 OK\r\n" +
					"Content-Type: application/x-ndjson\r\n" +
					"Content-Length: 1000\r\n" +
					"Connection: X-Upstream-Hop\r\n" +
					"Keep-Alive: timeout=5\r\n" +
					"Proxy-Authenticate: Basic realm=\"upstream\"\r\n" +
					"X-Upstream-Hop: secret\r\n" +
					"X-Upstream-Tag: end-to-end\r\n" +
					"\r\n" +
					`{"done":false}`
			},
			wantBody: `{"done":false}`,
			wantLen:  "1000",
			wantCut:  true,
		},
		{
			name: "peer dies mid-stream of an endless-length body",
			reply: func(_ string) string {
				return chunked(`{"done":false}`, false)
			},
			wantBody:    `{"done":false}`,
			wantLen:     "",
			wantChunked: true,
			wantCut:     true,
		},
		{
			name: "peer delivers the whole declared body",
			reply: func(_ string) string {
				body := `{"done":true}`

				return "HTTP/1.1 200 OK\r\n" +
					"Content-Type: application/x-ndjson\r\n" +
					"Content-Length: " + strconv.Itoa(len(body)) + "\r\n" +
					"X-Upstream-Tag: end-to-end\r\n" +
					"\r\n" +
					body
			},
			wantBody: `{"done":true}`,
			wantLen:  strconv.Itoa(len(`{"done":true}`)),
		},
		{
			name: "peer delivers the whole streamed body",
			reply: func(_ string) string {
				return chunked(`{"done":true}`, true)
			},
			wantBody:    `{"done":true}`,
			wantLen:     "",
			wantChunked: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clientURL := ingressToPeer(t, paths, rawReply(t, tc.reply).URL)

			httpClient := &http.Client{Timeout: 10 * time.Second}

			resp, err := httpClient.Post(clientURL+"/api/generate", "application/json",
				strings.NewReader(`{"model":"llama3.2:latest","prompt":"hi"}`))
			require.NoError(t, err)

			defer resp.Body.Close()

			assert.Equal(t, http.StatusOK, resp.StatusCode)
			assert.Equal(t, tc.wantLen, resp.Header.Get("Content-Length"),
				"a declared length must stay honest: it is what makes a short body detectable")
			assert.Equal(t, tc.wantChunked, len(resp.TransferEncoding) == 1 && resp.TransferEncoding[0] == "chunked")

			assert.Equal(t, "end-to-end", resp.Header.Get("X-Upstream-Tag"),
				"end-to-end headers must survive the tunnel")

			for _, hop := range []string{"Keep-Alive", "Proxy-Authenticate", "X-Upstream-Hop"} {
				assert.Empty(t, resp.Header.Get(hop), "%s is connection-specific and must not be relayed", hop)
			}

			body, readErr := io.ReadAll(resp.Body)

			assert.Equal(t, tc.wantBody, string(body))

			if tc.wantCut {
				require.Error(t, readErr,
					"a body cut short of the peer's final chunk must not read as a complete answer")
			} else {
				require.NoError(t, readErr)
			}
		})
	}
}
