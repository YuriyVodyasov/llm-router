package ingress

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

// rawReply serves reply(method) verbatim on a hijacked connection. A normal Go
// handler cannot produce what this test needs: a Content-Length that disagrees
// with the bytes that follow, or hop-by-hop fields the server would replace
// with its own.
func rawReply(t *testing.T, reply func(method string) string) *httptest.Server {
	t.Helper()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Consume the request first: closing the connection while the client
		// is still sending would surface as a write error on its side, not as
		// the truncation under test.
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

// TestProxyLocalResponseHeaders is the P2-G regression for the local path.
//
// copyHeaders copied the upstream response head into the client reply verbatim,
// so the connection-specific fields of RFC 9110 §7.6.1 (Keep-Alive,
// Proxy-Authenticate, and anything the upstream's Connection names) reached the
// client. Worse, a body the local Ollama never finished reached it as a normally
// completed response: the read loop broke on the error and returned, and
// net/http framed the relay as complete (a terminating chunk, or a clean close
// when the length had been forwarded), so a truncated NDJSON stream looked like
// a whole generation.
func TestProxyLocalResponseHeaders(t *testing.T) {
	// An upstream that dies mid-body: it declares 1000 bytes, writes 14, and
	// names X-Upstream-Hop as connection-specific (RFC 9110 §7.6.1).
	truncated := func(_ string) string {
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
	}

	complete := func(_ string) string {
		body := `{"done":true}`

		return "HTTP/1.1 200 OK\r\n" +
			"Content-Type: application/x-ndjson\r\n" +
			"Content-Length: " + strconv.Itoa(len(body)) + "\r\n" +
			"X-Upstream-Tag: end-to-end\r\n" +
			"\r\n" +
			body
	}

	// A HEAD reply carries the length of the body a GET would return and no
	// body of its own.
	headOnly := func(_ string) string {
		return "HTTP/1.1 200 OK\r\n" +
			"Content-Type: application/json\r\n" +
			"Content-Length: 1000\r\n" +
			"X-Upstream-Tag: end-to-end\r\n" +
			"\r\n"
	}

	// An error reply cut in the middle: buffered verbatim for the client, and
	// only the missing terminating chunk marks the message as incomplete.
	truncatedError := func(_ string) string {
		return "HTTP/1.1 500 Internal Server Error\r\n" +
			"Content-Type: application/json\r\n" +
			"Transfer-Encoding: chunked\r\n" +
			"X-Upstream-Tag: end-to-end\r\n" +
			"\r\n" +
			"10\r\n{\"error\":\"boom\"}\r\n"
	}

	cases := []struct {
		name        string
		reply       func(method string) string
		method      string
		wantStatus  int
		wantBody    string
		wantLen     string
		wantContent string
		wantAborted bool
	}{
		{
			name:        "truncated body aborts the response instead of ending it",
			reply:       truncated,
			method:      http.MethodPost,
			wantStatus:  http.StatusOK,
			wantBody:    `{"done":false}`,
			wantLen:     "1000",
			wantContent: "application/x-ndjson",
			wantAborted: true,
		},
		{
			name:        "complete body ends normally and keeps its length",
			reply:       complete,
			method:      http.MethodPost,
			wantStatus:  http.StatusOK,
			wantBody:    `{"done":true}`,
			wantLen:     strconv.Itoa(len(`{"done":true}`)),
			wantContent: "application/x-ndjson",
			wantAborted: false,
		},
		{
			name:        "bodyless reply is not mistaken for a truncation",
			reply:       headOnly,
			method:      http.MethodHead,
			wantStatus:  http.StatusOK,
			wantBody:    "",
			wantLen:     "1000",
			wantContent: "application/json",
			wantAborted: false,
		},
		{
			name:        "truncated error reply is not passed off as complete either",
			reply:       truncatedError,
			method:      http.MethodPost,
			wantStatus:  http.StatusInternalServerError,
			wantBody:    `{"error":"boom"}`,
			wantLen:     "",
			wantContent: "application/json",
			wantAborted: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			upstream := rawReply(t, tc.reply)
			srv := routerServer(t, upstream.URL, nil)

			rec := httptest.NewRecorder()
			req := httptest.NewRequest(tc.method, "/api/generate", strings.NewReader(`{"model":"m"}`))
			req.RequestURI = "/api/generate"

			// The handler may abort with http.ErrAbortHandler; recover it here so
			// the assertion can tell an abort from a clean return, and keep a
			// timeout so a hanging handler fails instead of blocking the suite.
			aborted := make(chan any, 1)

			go func() {
				defer func() { aborted <- recover() }()

				srv.proxyLocalAttempt(rec, req, []byte(`{"model":"m"}`), true, time.Now(), true)
			}()

			select {
			case recovered := <-aborted:
				if tc.wantAborted {
					assert.Equal(t, http.ErrAbortHandler, recovered,
						"a body cut short must abort the response, not end it cleanly")
				} else {
					assert.Nil(t, recovered)
				}
			case <-time.After(8 * time.Second):
				t.Fatal("proxyLocalAttempt did not return")
			}

			res := rec.Result()
			defer res.Body.Close()

			assert.Equal(t, tc.wantStatus, res.StatusCode)
			assert.Equal(t, tc.wantBody, rec.Body.String())
			assert.Equal(t, tc.wantLen, res.Header.Get("Content-Length"))

			// End-to-end headers survive.
			assert.Equal(t, tc.wantContent, res.Header.Get("Content-Type"))
			assert.Equal(t, "end-to-end", res.Header.Get("X-Upstream-Tag"))

			// Connection-specific fields stay on their hop.
			for _, hop := range []string{"Keep-Alive", "Proxy-Authenticate", "X-Upstream-Hop"} {
				assert.Empty(t, res.Header.Get(hop), "%s is connection-specific and must not be relayed", hop)
			}
		})
	}
}
