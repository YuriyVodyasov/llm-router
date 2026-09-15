package llmstat

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestHealthBusy exercises the /health probe across the statuses llama-server
// emits (busy via flat or nested error, plus ok/loading/error and the failure
// modes that must read as "no signal" so the caller keeps its last good).
func TestHealthBusy(t *testing.T) {
	tests := []struct {
		name     string
		body     string
		status   int
		refused  bool
		wantBusy bool
		wantOK   bool
	}{
		{
			name:     "top-level no slot is busy",
			body:     `{"status":"no slot available"}`,
			wantBusy: true,
			wantOK:   true,
		},
		{
			name:     "nested no slot is busy",
			body:     `{"error":{"message":"no slot available"}}`,
			wantBusy: true,
			wantOK:   true,
		},
		{
			name:     "ok is free",
			body:     `{"status":"ok"}`,
			wantBusy: false,
			wantOK:   true,
		},
		{
			name:     "loading is free",
			body:     `{"status":"loading model"}`,
			wantBusy: false,
			wantOK:   true,
		},
		{
			name:     "error status is free",
			body:     `{"status":"error","error":{"message":"out of memory"}}`,
			wantBusy: false,
			wantOK:   true,
		},
		{
			name:     "non-200 is no signal",
			body:     `{"status":"ok"}`,
			status:   http.StatusBadGateway,
			wantBusy: false,
			wantOK:   false,
		},
		{
			name:     "undecodable body is no signal",
			body:     `not json`,
			wantBusy: false,
			wantOK:   false,
		},
		{
			name:     "connection refused is no signal",
			refused:  true,
			wantBusy: false,
			wantOK:   false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			port := startProbe(t, tt.body, tt.status, tt.refused)

			busy, ok := HealthBusy(context.Background(), &http.Client{Timeout: 2 * time.Second}, port)

			assert.Equal(t, tt.wantBusy, busy, "busy")
			assert.Equal(t, tt.wantOK, ok, "ok")
		})
	}
}

// startProbe returns the port to probe. For a refused case it opens and closes a
// listener so the port is free (connection refused); otherwise it stands up an
// httptest server on 127.0.0.1 answering with the given body and status.
func startProbe(t *testing.T, body string, status int, refused bool) int {
	t.Helper()

	if refused {
		return closedPort(t)
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if status != 0 && status != http.StatusOK {
			w.WriteHeader(status)
		}

		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(server.Close)

	return listenerPort(server.Listener.Addr())
}

// closedPort hands back a port nothing is currently listening on, so the probe
// sees a connection refused.
func closedPort(t *testing.T) int {
	t.Helper()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	port := listenerPort(listener.Addr())

	require.NoError(t, listener.Close())

	return port
}

// listenerPort extracts the port from a listener address, checking the assertion;
// a non-TCP address is a test setup error.
func listenerPort(addr net.Addr) int {
	tcp, ok := addr.(*net.TCPAddr)
	if !ok {
		return 0
	}

	return tcp.Port
}

// busySlotStatus is pure; cover it directly without a live server.
func TestBusySlotStatus(t *testing.T) {
	tests := []struct {
		name string
		resp healthResponse
		want bool
	}{
		{
			name: "flat busy",
			resp: healthResponse{Status: healthBusyStatus},
			want: true,
		},
		{
			name: "nested busy",
			resp: healthResponse{Error: &struct {
				Message string `json:"message"`
			}{Message: healthBusyStatus}},
			want: true,
		},
		{
			name: "flat free",
			resp: healthResponse{Status: "ok"},
			want: false,
		},
		{
			name: "nil error not busy",
			resp: healthResponse{Status: "error"},
			want: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, busySlotStatus(tt.resp), "busy")
		})
	}
}
