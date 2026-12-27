package ingress

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestBuildLocalRequestPreservesEscaping is the P2-F regression.
//
// buildLocalRequest joined the client's *decoded* r.URL.Path into the local
// Ollama URL, so escapes that matter for routing were resolved before the
// request left the node: "/api/%2e%2e/api/tags" went out as the literal
// "/api/../api/tags" (a path traversal the client could not perform with a
// correctly escaped request), and "/api/a%2Fb" collapsed into two segments.
// The upstream request URI must stay byte-faithful to what the client sent.
func TestBuildLocalRequestPreservesEscaping(t *testing.T) {
	cases := []struct {
		name    string
		base    string
		target  string
		wantURI string
	}{
		{
			name:    "percent-encoded dot segments stay encoded",
			base:    "http://127.0.0.1:11434",
			target:  "/api/%2e%2e/api/tags",
			wantURI: "/api/%2e%2e/api/tags",
		},
		{
			name:    "percent-encoded slash stays one segment",
			base:    "http://127.0.0.1:11434",
			target:  "/api/a%2Fb",
			wantURI: "/api/a%2Fb",
		},
		{
			name:    "base path prefix is joined, client escaping kept",
			base:    "http://127.0.0.1:11435/ollama/",
			target:  "/api/%2e%2e/x",
			wantURI: "/ollama/api/%2e%2e/x",
		},
		{
			name:    "ordinary path is unchanged",
			base:    "http://127.0.0.1:11434",
			target:  "/api/generate?keep_alive=5m",
			wantURI: "/api/generate?keep_alive=5m",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := routerServer(t, tc.base, nil)

			req := httptest.NewRequest(http.MethodPost, tc.target, strings.NewReader(`{"model":"m"}`))

			upstream, err := srv.buildLocalRequest(req, []byte(`{"model":"m"}`), true)
			require.NoError(t, err)

			assert.Equal(t, tc.wantURI, upstream.URL.RequestURI(),
				"the local upstream must receive the client's escaped request URI, not a decoded one")
		})
	}
}
