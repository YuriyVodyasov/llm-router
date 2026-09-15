package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// providerServer stands in for an OpenAI-compatible endpoint, replaying the
// given SSE/JSON body and capturing the request it received.
func providerServer(t *testing.T, status int, body string, capture *capturedRequest) *httptest.Server {
	t.Helper()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if capture != nil {
			*capture = captureRequest(r)
		}

		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(status)

		_, _ = io.Copy(w, strings.NewReader(body))
	}))
	t.Cleanup(server.Close)

	return server
}

func TestBuildOpenAIRequestChat(t *testing.T) {
	cfg := &Config{BaseURL: "https://api.example.com/", APIKey: "sk-123",
		ModelMap: map[string]string{"llama3.2:70b": "openai/llama3.1"}}

	stream := true

	req := ollamaRequest{
		Model: "llama3.2:70b",
		Messages: []ollamaMsg{
			{Role: "system", Content: "be terse"},
			{Role: "user", Content: "hello"},
		},
		Stream: &stream,
	}

	httpReq, err := buildOpenAIRequest(context.Background(), cfg, req, true)
	require.NoError(t, err)

	assert.Equal(t, "https://api.example.com/v1/chat/completions", httpReq.URL.String())
	assert.Equal(t, "Bearer sk-123", httpReq.Header.Get("Authorization"))
	assert.Equal(t, "application/json", httpReq.Header.Get("Content-Type"))

	var sent openAIRequest

	require.NoError(t, json.NewDecoder(httpReq.Body).Decode(&sent))
	assert.Equal(t, "openai/llama3.1", sent.Model)
	assert.True(t, sent.Stream)
	require.Len(t, sent.Messages, 2)
	assert.Equal(t, "system", sent.Messages[0].Role)
	assert.Equal(t, "user", sent.Messages[1].Role)
}

func TestBuildOpenAIRequestGenerate(t *testing.T) {
	cfg := &Config{BaseURL: "https://api.example.com",
		ModelMap: map[string]string{"tinyllama": "openai/tinylama"}}

	nonStream := false

	req := ollamaRequest{Model: "tinyllama", Prompt: "hi", System: "sys", Stream: &nonStream}

	httpReq, err := buildOpenAIRequest(context.Background(), cfg, req, false)
	require.NoError(t, err)

	var sent openAIRequest

	require.NoError(t, json.NewDecoder(httpReq.Body).Decode(&sent))
	assert.Equal(t, "openai/tinylama", sent.Model)
	assert.False(t, sent.Stream)
	require.Len(t, sent.Messages, 2)
	assert.Equal(t, "sys", sent.Messages[0].Content)
	assert.Equal(t, "user", sent.Messages[1].Role)
	assert.Equal(t, "hi", sent.Messages[1].Content)
}

func TestBuildOpenAIRequestNoMapping(t *testing.T) {
	cfg := &Config{BaseURL: "https://api.example.com", ModelMap: map[string]string{"a": "b"}}

	_, err := buildOpenAIRequest(context.Background(), cfg, ollamaRequest{Model: "unmapped"}, true)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "unmapped")
}

func TestWriteNonStreamedResponseChat(t *testing.T) {
	provider := `{"choices":[{"message":{"role":"assistant","content":"world"}}]}`

	var out bytes.Buffer

	err := writeNonStreamedResponse(&out, "llama3.2:70b", "/api/chat", strings.NewReader(provider))
	require.NoError(t, err)

	var got chatResponse

	require.NoError(t, json.Unmarshal(out.Bytes(), &got))
	assert.Equal(t, "llama3.2:70b", got.Model)
	assert.Equal(t, "world", got.Message.Content)
	assert.True(t, got.Done)
	assert.Equal(t, "stop", got.DoneReason)
}

func TestWriteNonStreamedResponseGenerate(t *testing.T) {
	provider := `{"choices":[{"delta":{"content":"hello"},"message":{"content":"hello"}}]}`

	var out bytes.Buffer

	err := writeNonStreamedResponse(&out, "tinyllama", "/api/generate", strings.NewReader(provider))
	require.NoError(t, err)

	var got generateResponse

	require.NoError(t, json.Unmarshal(out.Bytes(), &got))
	assert.Equal(t, "hello", got.Response)
	assert.True(t, got.Done)
}

func TestWriteStreamedResponseChat(t *testing.T) {
	provider := "data: " + `{"choices":[{"delta":{"content":"hel"}}]}` + "\n\n" +
		"data: " + `{"choices":[{"delta":{"content":"lo"}}]}` + "\n\n" +
		"data: [DONE]\n\n"

	var out bytes.Buffer

	err := writeStreamedResponse(&out, "llama3.2:70b", "/api/chat", strings.NewReader(provider))
	require.NoError(t, err)

	lines := nonEmptyLines(out.String())
	require.Len(t, lines, 3)

	var first, second chatResponse

	require.NoError(t, json.Unmarshal([]byte(lines[0]), &first))
	require.NoError(t, json.Unmarshal([]byte(lines[1]), &second))
	assert.Equal(t, "hel", first.Message.Content)
	assert.False(t, first.Done)
	assert.Equal(t, "lo", second.Message.Content)
	assert.Equal(t, "assistant", second.Message.Role)

	var done chatResponse

	require.NoError(t, json.Unmarshal([]byte(lines[2]), &done))
	assert.True(t, done.Done)
}

func TestWriteStreamedResponseGenerate(t *testing.T) {
	provider := "data: " + `{"choices":[{"delta":{"content":"A"}}]}` + "\n\n" +
		"data: " + `{"choices":[{"delta":{"content":"B"}}]}` + "\n\n" +
		"data: [DONE]\n\n"

	var out bytes.Buffer

	err := writeStreamedResponse(&out, "tinyllama", "/api/generate", strings.NewReader(provider))
	require.NoError(t, err)

	lines := nonEmptyLines(out.String())

	var first, last generateResponse

	require.NoError(t, json.Unmarshal([]byte(lines[0]), &first))
	require.NoError(t, json.Unmarshal([]byte(lines[len(lines)-1]), &last))
	assert.Equal(t, "A", first.Response)
	assert.False(t, first.Done)
	assert.True(t, last.Done)
}

func TestWriteErrorEvent(t *testing.T) {
	var out bytes.Buffer

	require.NoError(t, writeErrorEvent(&out, "boom"))

	var got ollamaError

	require.NoError(t, json.Unmarshal(out.Bytes(), &got))
	assert.Equal(t, "boom", got.Error)
}

func TestDoStreamChatEndToEnd(t *testing.T) {
	var capture capturedRequest

	body := "data: " + `{"choices":[{"delta":{"content":"hi"}}]}` + "\n\n" +
		"data: [DONE]\n\n"

	server := providerServer(t, http.StatusOK, body, &capture)

	h, err := New(&Config{BaseURL: server.URL, APIKey: "sk-x",
		ModelMap: map[string]string{"llama3.2": "m"}})
	require.NoError(t, err)

	ollamaBody := `{"model":"llama3.2","messages":[{"role":"user","content":"hello"}],"stream":true}`

	got := readAll(t, h, http.MethodPost, "/api/chat", ollamaBody)

	assert.NotEmpty(t, got)
	assert.Equal(t, "Bearer sk-x", capture.auth)
	assert.Contains(t, capture.body, "hello")
}

func TestDoNonStreamGenerateEndToEnd(t *testing.T) {
	server := providerServer(t, http.StatusOK,
		`{"choices":[{"message":{"content":"answer"}}]}`, nil)

	h, err := New(&Config{BaseURL: server.URL, ModelMap: map[string]string{"t": "m"}})
	require.NoError(t, err)

	got := readAll(t, h, http.MethodPost, "/api/generate",
		`{"model":"t","prompt":"hi","stream":false}`)

	var resp generateResponse

	require.NoError(t, json.Unmarshal(bytes.TrimSpace([]byte(got)), &resp))
	assert.Equal(t, "answer", resp.Response)
	assert.True(t, resp.Done)
}

func TestDoProviderErrorEmitsOllamaEnvelope(t *testing.T) {
	server := providerServer(t, http.StatusBadGateway, `{"error":{"message":"nope"}}`, nil)

	h, err := New(&Config{BaseURL: server.URL, ModelMap: map[string]string{"t": "m"}})
	require.NoError(t, err)

	got := readAll(t, h, http.MethodPost, "/api/generate",
		`{"model":"t","prompt":"hi","stream":false}`)

	var resp ollamaError

	require.NoError(t, json.Unmarshal(bytes.TrimSpace([]byte(got)), &resp))
	assert.Equal(t, "nope", resp.Error)
}

func TestDoUnmappedModelEmitsError(t *testing.T) {
	h, err := New(&Config{BaseURL: "http://127.0.0.1:1", ModelMap: map[string]string{"a": "b"}})
	require.NoError(t, err)

	got := readAll(t, h, http.MethodPost, "/api/generate", `{"model":"nope","prompt":"hi"}`)

	var resp ollamaError

	require.NoError(t, json.Unmarshal(bytes.TrimSpace([]byte(got)), &resp))
	assert.Contains(t, resp.Error, "nope")
}

func TestDoRejectsNonPOST(t *testing.T) {
	h, err := New(&Config{BaseURL: "http://127.0.0.1:1", ModelMap: map[string]string{"a": "b"}})
	require.NoError(t, err)

	got := readAll(t, h, http.MethodGet, "/api/generate", "")

	var resp ollamaError

	require.NoError(t, json.Unmarshal(bytes.TrimSpace([]byte(got)), &resp))
	assert.NotEmpty(t, resp.Error)
}

// readAll runs a Do call and consumes the returned reader into a string.
func readAll(t *testing.T, h *Handler, method, path, ollamaBody string) string {
	t.Helper()

	reader, err := h.Do(context.Background(), method, path, strings.NewReader(ollamaBody))
	require.NoError(t, err)
	defer reader.Close()

	data, err := io.ReadAll(reader)
	require.NoError(t, err)

	return string(data)
}

// capturedRequest holds the provider request a test wants to inspect.
type capturedRequest struct {
	auth string
	body string
}

func captureRequest(r *http.Request) capturedRequest {
	var body bytes.Buffer

	_, _ = io.Copy(&body, r.Body)

	return capturedRequest{auth: r.Header.Get("Authorization"), body: body.String()}
}

// nonEmptyLines splits NDJSON into non-empty lines.
func nonEmptyLines(s string) []string {
	fields := strings.Split(strings.TrimRight(s, "\n"), "\n")

	out := make([]string, 0, len(fields))

	for _, line := range fields {
		if line != "" {
			out = append(out, line)
		}
	}

	return out
}
