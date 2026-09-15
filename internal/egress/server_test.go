package egress

import (
	"net/http"
	"net/http/httptest"
	"testing"

	flatbuffers "github.com/google/flatbuffers/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/YuriyVodyasov/llm-router/internal/gen/tunnel"
	"github.com/YuriyVodyasov/llm-router/internal/tunnelfb"
)

func TestWSForwardableHeaders(t *testing.T) {
	const (
		wsHeaderProtocol = "Sec-WebSocket-Protocol"
		wsHeaderKey      = "Sec-WebSocket-Key"
	)

	req := httptest.NewRequest(http.MethodGet, "/ws", http.NoBody)
	req.Header.Set(wsHeaderProtocol, "chat")
	req.Header.Set(wsHeaderKey, "dGhlIHNhbXBsZQ==")
	req.Header.Set("X-Ignored", "1")
	req.Header.Set("Authorization", "secret")

	frame := tunnelfb.BuildHTTPRequest(1, req, true)
	msg := tunnelfb.ParseMessage(frame)

	table := &flatbuffers.Table{}
	require.True(t, msg.Payload(table))

	reqTable := new(tunnel.HttpRequest)
	reqTable.Init(table.Bytes, table.Pos)

	hdr := wsForwardableHeaders(reqTable)

	assert.Equal(t, []string{"chat"}, hdr[http.CanonicalHeaderKey(wsHeaderProtocol)])
	assert.Equal(t, []string{"dGhlIHNhbXBsZQ=="}, hdr[http.CanonicalHeaderKey(wsHeaderKey)])
	assert.Empty(t, hdr.Get("X-Ignored"), "non-handshake headers must not be forwarded")
	assert.Empty(t, hdr.Get("Authorization"), "auth headers must not be forwarded")
}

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
	}

	for _, tt := range tests {
		assert.Equal(t, tt.want, statusLabel(tt.code), "code %d", tt.code)
	}
}
