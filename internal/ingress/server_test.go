package ingress

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestIsWebSocketRequest(t *testing.T) {
	tests := []struct {
		name       string
		upgradeHdr string
		wantIsWS   bool
	}{
		{name: "websocket upgrade", upgradeHdr: "websocket", wantIsWS: true},
		{name: "mixed case", upgradeHdr: "WebSocket", wantIsWS: true},
		{name: "other protocol", upgradeHdr: "h2c", wantIsWS: false},
		{name: "no header", upgradeHdr: "", wantIsWS: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/", http.NoBody)
			if tt.upgradeHdr != "" {
				req.Header.Set("Upgrade", tt.upgradeHdr)
			}

			assert.Equal(t, tt.wantIsWS, isWebSocketRequest(req))
		})
	}
}

func TestNextReqIDMonotonic(t *testing.T) {
	srv := &server{}

	first := srv.nextReqID()
	second := srv.nextReqID()

	assert.Greater(t, second, first, "request ids must grow")
	assert.NotZero(t, srv.reqID.Load())
}
