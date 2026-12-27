package metrics

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestStatusLabel(t *testing.T) {
	tests := []struct {
		code int
		want string
	}{
		{code: 200, want: "OK"},
		{code: 404, want: "Not Found"},
		{code: 502, want: "Bad Gateway"},
		{code: 99, want: "unknown"},
		{code: 600, want: "unknown"},
		{code: 105, want: "unknown"}, // in-range code with no text: "unknown", never ""
	}

	for _, tt := range tests {
		assert.Equal(t, tt.want, StatusLabel(tt.code), "code %d", tt.code)
	}
}

func TestHandlerServesTunnelMetrics(t *testing.T) {
	const role = "test"

	RequestsTotal.WithLabelValues(role, http.MethodGet, "200").Inc()
	BytesTransferred.WithLabelValues(role, DirOut).Add(42)
	ActiveStreams.WithLabelValues(role).Set(1)
	WSUpgrades.WithLabelValues(role, ResultAttempt).Inc()
	RequestDuration.WithLabelValues(role).Observe(0.5)

	rec := httptest.NewRecorder()

	Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", http.NoBody))

	res := rec.Result()

	require.Equal(t, http.StatusOK, res.StatusCode)

	body := rec.Body.String()
	assert.Contains(t, body, `tunnel_requests_total{code="200",method="GET",role="test"}`)
	assert.Contains(t, body, `tunnel_bytes_total{direction="out",role="test"}`)
	assert.Contains(t, body, `tunnel_active_streams{role="test"}`)
	assert.Contains(t, body, `tunnel_websocket_upgrades_total{result="attempt",role="test"}`)
}
