package router

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestProbeRequest(t *testing.T) {
	tests := []struct {
		name   string
		method string
		path   string
		prefix []byte
		want   Request
		status ScanStatus
	}{
		{
			name:   "model first, complete",
			method: http.MethodPost,
			path:   "/api/generate",
			prefix: []byte(`{"model":"llama3.2","prompt":"hi"}`),
			want:   Request{Model: "llama3.2", HasModel: true},
			status: ScanComplete,
		},
		{
			name:   "model found before truncation",
			method: http.MethodPost,
			path:   "/api/generate",
			prefix: []byte(`{"model":"llama3.2"`), // cut before the closing brace
			want:   Request{Model: "llama3.2", HasModel: true},
			status: ScanTruncated,
		},
		{
			name:   "model value cut mid-string",
			method: http.MethodPost,
			path:   "/api/generate",
			prefix: []byte(`{"model":"llam`),
			want:   Request{},
			status: ScanTruncated,
		},
		{
			name:   "model behind large earlier value, cut",
			method: http.MethodPost,
			path:   "/api/generate",
			prefix: []byte(`{"prompt":"aaaaaaaa`),
			want:   Request{},
			status: ScanTruncated,
		},
		{
			name:   "complete without model",
			method: http.MethodPost,
			path:   "/api/generate",
			prefix: []byte(`{"prompt":"hi"}`),
			want:   Request{},
			status: ScanComplete,
		},
		{
			name:   "optional num_ctx",
			method: http.MethodPost,
			path:   "/api/chat",
			prefix: []byte(`{"model":"qwen","options":{"num_ctx":8192,"seed":1}}`),
			want:   Request{Model: "qwen", HasModel: true, NumCtx: 8192, HasNumCtx: true},
			status: ScanComplete,
		},
		{
			name:   "options before model",
			method: http.MethodPost,
			path:   "/api/generate",
			prefix: []byte(`{"options":{"num_ctx":4096},"model":"m"}`),
			want:   Request{Model: "m", HasModel: true, NumCtx: 4096, HasNumCtx: true},
			status: ScanComplete,
		},
		{
			name:   "num_ctx as string ignored",
			method: http.MethodPost,
			path:   "/api/generate",
			prefix: []byte(`{"model":"m","options":{"num_ctx":"4096"}}`),
			want:   Request{Model: "m", HasModel: true},
			status: ScanComplete,
		},
		{
			name:   "num_ctx zero captured",
			method: http.MethodPost,
			path:   "/api/generate",
			prefix: []byte(`{"model":"m","options":{"num_ctx":0}}`),
			want:   Request{Model: "m", HasModel: true, NumCtx: 0, HasNumCtx: true},
			status: ScanComplete,
		},
		{
			name:   "garbage body",
			method: http.MethodPost,
			path:   "/api/generate",
			prefix: []byte(`not-json`),
			want:   Request{},
			status: ScanTruncated,
		},
		{
			name:   "empty prefix",
			method: http.MethodPost,
			path:   "/api/generate",
			prefix: nil,
			want:   Request{},
			status: ScanTruncated,
		},
		{
			name:   "wrong method",
			method: http.MethodGet,
			path:   "/api/generate",
			prefix: []byte(`{"model":"x"}`),
			want:   Request{},
			status: ScanComplete,
		},
		{
			name:   "unroutable path",
			method: http.MethodPost,
			path:   "/api/pull",
			prefix: []byte(`{"model":"x"}`),
			want:   Request{},
			status: ScanComplete,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, status := ProbeRequest(tt.method, tt.path, tt.prefix)
			assert.Equal(t, tt.want, got)
			assert.Equal(t, tt.status, status)
		})
	}
}

func TestProbeRequestExtendingPrefixResolvesTruncation(t *testing.T) {
	first := []byte(`{"model":"llam`)

	got, status := ProbeRequest(http.MethodPost, "/api/generate", first)
	assert.Equal(t, Request{}, got)
	assert.Equal(t, ScanTruncated, status)

	// The caller drained one more chunk and concatenated it.
	extended := append(append([]byte{}, first...), []byte(`a3.2","prompt":"hi"}`)...)

	got, status = ProbeRequest(http.MethodPost, "/api/generate", extended)
	assert.Equal(t, Request{Model: "llama3.2", HasModel: true}, got)
	assert.Equal(t, ScanComplete, status)
}

func TestProbeRequestBigValuesSkippedWithinPrefix(t *testing.T) {
	// A huge base64 payload inside messages, then the model: the walker skips
	// the string value without materializing it, but still finds model.
	prefix := []byte(`{"messages":[{"role":"user","content":"` + strRepeat(`A`, 1<<16) + `"}],"model":"llava"}`)

	got, status := ProbeRequest(http.MethodPost, "/api/chat", prefix)
	assert.Equal(t, Request{Model: "llava", HasModel: true}, got)
	assert.Equal(t, ScanComplete, status)
}

func strRepeat(s string, n int) string {
	out := make([]byte, 0, len(s)*n)
	for range n {
		out = append(out, s...)
	}

	return string(out)
}

func TestParseRequestNumCtx(t *testing.T) {
	req := ParseRequest(http.MethodPost, "/api/generate", []byte(`{"model":"m","options":{"num_ctx":32768}}`))

	assert.Equal(t, "m", req.Model)
	assert.True(t, req.HasModel)
	assert.Equal(t, int64(32768), req.NumCtx)
	assert.True(t, req.HasNumCtx)
}
