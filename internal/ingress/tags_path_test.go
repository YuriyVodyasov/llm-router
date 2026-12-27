package ingress

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/YuriyVodyasov/llm-router/internal/ingress/tags"
	"github.com/YuriyVodyasov/llm-router/internal/membership"
	"github.com/YuriyVodyasov/llm-router/internal/tunnelfb"
)

// TestAggregatedTagsRoute serves /api/tags through the ingress handleHTTP
// path in router mode: the cache is built and the payload comes from the
// tags package.
func TestAggregatedTagsRoute(t *testing.T) {
	srv := &server{
		cfg: Config{
			SelfModels: func() []tunnelfb.ModelEntry {
				return []tunnelfb.ModelEntry{{Name: "local-model", Size: 1}}
			},
			Peers: func() []membership.Peer {
				return []membership.Peer{}
			},
		},
	}
	srv.tags = tags.New(srv, tags.DefaultTTL)

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/tags", http.NoBody)
	req.RequestURI = "/api/tags"

	srv.handleHTTP(rec, req)

	res := rec.Result()
	require.Equal(t, http.StatusOK, res.StatusCode)
	require.Equal(t, "application/json", res.Header.Get("Content-Type"))

	var payload struct {
		Models []struct {
			Name string `json:"name"`
		} `json:"models"`
	}

	require.NoError(t, json.NewDecoder(res.Body).Decode(&payload))

	names := make([]string, 0, len(payload.Models))
	for _, m := range payload.Models {
		names = append(names, m.Name)
	}

	assert.Contains(t, names, "local-model")
}
