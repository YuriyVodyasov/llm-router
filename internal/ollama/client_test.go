package ollama

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/YuriyVodyasov/llm-router/internal/tunnelfb"
)

// stubServer stands in for a local Ollama, answering every request with the
// given body and status; a trailing slash keeps it on the client URL to
// exercise the trim path. The returned path probe yields the last request path.
func stubServer(t *testing.T, body string, status int, trailing bool) (string, *string) {
	t.Helper()

	path := new(string)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		*path = r.URL.Path

		if status != http.StatusOK {
			w.WriteHeader(status)
		}

		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(server.Close)

	base := server.URL
	if trailing {
		base += "/"
	}

	return base, path
}

func TestModels(t *testing.T) {
	tests := []struct {
		name     string
		body     string
		status   int
		trailing bool
		want     []tunnelfb.ModelEntry
		wantErr  bool
	}{
		{
			name:   "parses model entries",
			body:   `{"models":[{"name":"llama3.2:latest","size":20194},{"name":"qwen2.5:7b","size":4700000}]}`,
			status: http.StatusOK,
			want:   []tunnelfb.ModelEntry{{Name: "llama3.2:latest", Size: 20194}, {Name: "qwen2.5:7b", Size: 4700000}},
		},
		{
			name:   "empty registry is a valid empty result",
			body:   `{"models":[]}`,
			status: http.StatusOK,
			want:   []tunnelfb.ModelEntry{},
		},
		{
			name:     "trailing slash on base url is tolerated",
			body:     `{"models":[{"name":"m","size":1}]}`,
			status:   http.StatusOK,
			trailing: true,
			want:     []tunnelfb.ModelEntry{{Name: "m", Size: 1}},
		},
		{
			name:    "non-200 status is an error",
			body:    `{"error":"nope"}`,
			status:  http.StatusTeapot,
			wantErr: true,
		},
		{
			name:    "undecodable body is an error",
			body:    `not json`,
			status:  http.StatusOK,
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			baseURL, path := stubServer(t, tt.body, tt.status, tt.trailing)

			models, err := Models(context.Background(), baseURL)

			if tt.wantErr {
				require.Error(t, err, "expected error for status %d", tt.status)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, "/api/tags", *path, "client must hit /api/tags")
			assert.Equal(t, tt.want, models)
		})
	}
}

// TestProcesses covers the /api/ps resident-model fetch the occupied heuristic
// relies on: a trailing slash is tolerated, an empty list is a valid result, and
// a non-200 or bad body is an error.
func TestProcesses(t *testing.T) {
	now := time.Now().Unix()

	tests := []struct {
		name     string
		body     string
		status   int
		trailing bool
		want     []Process
		wantErr  bool
	}{
		{
			name:   "parses resident processes",
			body:   `{"processes":[{"name":"llama3.2","size_vram":4096,"expires_at":` + strconv.FormatInt(now+60, 10) + `}]}`,
			status: http.StatusOK,
			want:   []Process{{Name: "llama3.2", SizeVRAM: 4096, ExpiryAt: now + 60}},
		},
		{
			name:   "no resident models is a valid empty result",
			body:   `{"processes":[]}`,
			status: http.StatusOK,
			want:   []Process{},
		},
		{
			name:     "trailing slash on base url is tolerated",
			body:     `{"processes":[{"name":"m","size_vram":1,"expires_at":0}]}`,
			status:   http.StatusOK,
			trailing: true,
			want:     []Process{{Name: "m", SizeVRAM: 1}},
		},
		{
			name:    "non-200 status is an error",
			body:    `{"error":"nope"}`,
			status:  http.StatusTeapot,
			wantErr: true,
		},
		{
			name:    "undecodable body is an error",
			body:    `not json`,
			status:  http.StatusOK,
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			baseURL, path := stubServer(t, tt.body, tt.status, tt.trailing)

			procs, err := Processes(context.Background(), baseURL)

			if tt.wantErr {
				require.Error(t, err, "expected error for status %d", tt.status)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, "/api/ps", *path, "client must hit /api/ps")
			assert.Equal(t, tt.want, procs)
		})
	}
}
