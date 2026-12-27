package gateway

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
)

// ollamaChatCompletionPath is the OpenAI-compatible endpoint every Ollama
// /api/generate and /api/chat request maps to.
const ollamaChatCompletionPath = "/v1/chat/completions"

// errNoProviderModel is returned when a request model has no provider mapping.
var errNoProviderModel = errors.New("gateway: no provider model mapped")

// ollamaRequest mirrors the subset of /api/generate and /api/chat we consume in
// v1: model, prompt/messages, stream flag. Options (num_ctx/temperature) are
// intentionally not translated yet (deferred; TODO GW-6).
type ollamaRequest struct {
	Model    string      `json:"model"`
	Prompt   string      `json:"prompt"`
	System   string      `json:"system"`
	Messages []ollamaMsg `json:"messages"`
	Stream   *bool       `json:"stream"`
}

// ollamaMsg is one Ollama message (and the content of a chat response).
type ollamaMsg struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

// openAIMsg is one OpenAI message.
type openAIMsg struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

// openAIRequest is the OpenAI /v1/chat/completions body we build.
type openAIRequest struct {
	Model    string      `json:"model"`
	Messages []openAIMsg `json:"messages"`
	Stream   bool        `json:"stream"`
}

// openAIChoice is one response choice, for both the non-streaming and the
// streaming (delta) shapes.
type openAIChoice struct {
	Message openAIMsg `json:"message"`
	Delta   openAIMsg `json:"delta"`
}

// openAIChatResponse is the OpenAI /v1/chat/completions body, non-stream and
// (per event) stream.
type openAIChatResponse struct {
	Choices []openAIChoice `json:"choices"`
	Error   *struct {
		Message string `json:"message"`
		Type    string `json:"type"`
	} `json:"error,omitempty"`
}

// generateResponse is the Ollama /api/generate NDJSON line shape we emit.
type generateResponse struct {
	Model      string `json:"model"`
	CreatedAt  string `json:"created_at,omitempty"`
	Response   string `json:"response,omitempty"`
	Done       bool   `json:"done"`
	DoneReason string `json:"done_reason,omitempty"`
}

// chatResponse is the Ollama /api/chat NDJSON line shape we emit.
type chatResponse struct {
	Model      string    `json:"model"`
	Message    ollamaMsg `json:"message"`
	Done       bool      `json:"done"`
	DoneReason string    `json:"done_reason,omitempty"`
}

// ollamaError is Ollama's error envelope, emitted as a single NDJSON event.
type ollamaError struct {
	Error string `json:"error"`
}

// parseOllamaRequest decodes a tunneled Ollama request body.
func parseOllamaRequest(body io.Reader) (ollamaRequest, error) {
	var req ollamaRequest

	dec := json.NewDecoder(body)
	dec.DisallowUnknownFields()

	err := dec.Decode(&req)
	if err != nil {
		return ollamaRequest{}, fmt.Errorf("gateway: decode ollama request: %w", err)
	}

	return req, nil
}

// streaming reports whether the client asked for a streamed answer; Ollama
// defaults to streaming when the flag is absent, so nil means true.
func (r ollamaRequest) streaming() bool {
	return r.Stream == nil || *r.Stream
}

// buildOpenAIRequest turns a decoded Ollama request into an OpenAI
// /v1/chat/completions request against cfg, resolving the provider model.
func buildOpenAIRequest(
	ctx context.Context,
	cfg *Config,
	req ollamaRequest,
	stream bool,
) (*http.Request, error) {
	provider, ok := cfg.ModelFor(req.Model)
	if !ok {
		return nil, fmt.Errorf("%w: %s", errNoProviderModel, req.Model)
	}

	openAIReq := openAIRequest{Model: provider, Messages: messagesFor(req), Stream: stream}

	payload, err := json.Marshal(openAIReq)
	if err != nil {
		return nil, fmt.Errorf("gateway: marshal request: %w", err)
	}

	url := strings.TrimSuffix(cfg.BaseURL, "/") + ollamaChatCompletionPath

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(payload))
	if err != nil {
		return nil, fmt.Errorf("gateway: build request: %w", err)
	}

	httpReq.Header.Set("Content-Type", "application/json")

	if cfg.APIKey != "" {
		httpReq.Header.Set("Authorization", "Bearer "+cfg.APIKey)
	}

	return httpReq, nil
}

// messagesFor maps Ollama generate (prompt/system) or chat (messages) input to
// OpenAI messages.
func messagesFor(req ollamaRequest) []openAIMsg {
	if len(req.Messages) > 0 {
		out := make([]openAIMsg, 0, len(req.Messages))

		for _, msg := range req.Messages {
			out = append(out, toOpenAIMsg(msg))
		}

		return out
	}

	out := make([]openAIMsg, 0, 2) //nolint:mnd // at most system + user

	if req.System != "" {
		out = append(out, openAIMsg{Role: "system", Content: req.System})
	}

	out = append(out, openAIMsg{Role: "user", Content: req.Prompt})

	return out
}

// toOpenAIMsg copies an Ollama message to its OpenAI form.
func toOpenAIMsg(msg ollamaMsg) openAIMsg {
	return openAIMsg(msg)
}

// writeNonStreamedResponse decodes a single OpenAI JSON answer from r and writes
// one Ollama NDJSON event (with done=true) to out.
func writeNonStreamedResponse(out io.Writer, model, path string, r io.Reader) error {
	var resp openAIChatResponse

	err := json.NewDecoder(r).Decode(&resp)
	if err != nil {
		return fmt.Errorf("gateway: decode openai response: %w", err)
	}

	content := ""

	if len(resp.Choices) > 0 {
		content = contentOf(resp.Choices[0])
	}

	return emitOllama(out, model, path, content, true)
}

// writeStreamedResponse reads OpenAI server-sent events from r and emits one
// Ollama NDJSON event per non-empty content delta, then a terminal done event.
func writeStreamedResponse(out io.Writer, model, path string, r io.Reader) error {
	reader := bufio.NewReader(r)

	for {
		line, readErr := reader.ReadString('\n')

		if line != "" {
			writeErr := writeStreamedEvent(out, model, path, sseData(line))
			if writeErr != nil {
				return writeErr
			}
		}

		if readErr != nil {
			break
		}
	}

	return emitOllama(out, model, path, "", true)
}

// writeStreamedEvent decodes one OpenAI SSE payload and emits an Ollama event.
func writeStreamedEvent(out io.Writer, model, path, data string) error {
	if data == "" || data == "[DONE]" {
		return nil
	}

	var event openAIChatResponse

	err := json.Unmarshal([]byte(data), &event)
	if err != nil {
		return fmt.Errorf("gateway: decode openai event: %w", err)
	}

	if len(event.Choices) == 0 {
		return nil
	}

	content := contentOf(event.Choices[0])
	if content == "" {
		return nil
	}

	return emitOllama(out, model, path, content, false)
}

// contentOf extracts the text from a choice, preferring delta (stream) and
// falling back to message (non-stream).
func contentOf(choice openAIChoice) string {
	if choice.Delta.Content != "" {
		return choice.Delta.Content
	}

	return choice.Message.Content
}

// emitOllama writes one Ollama NDJSON event (generate or chat shape by path).
func emitOllama(out io.Writer, model, path, content string, done bool) error {
	payload, err := buildOllamaEvent(path, model, content, done)
	if err != nil {
		return err
	}

	return writeLine(out, payload)
}

// buildOllamaEvent marshals the Ollama event for the given endpoint shape.
func buildOllamaEvent(path, model, content string, done bool) ([]byte, error) {
	doneReason := ""
	if done {
		doneReason = "stop"
	}

	if strings.Contains(path, "chat") {
		event := chatResponse{
			Model:      model,
			Message:    ollamaMsg{Role: "assistant", Content: content},
			Done:       done,
			DoneReason: doneReason,
		}

		return json.Marshal(event)
	}

	event := generateResponse{
		Model:      model,
		CreatedAt:  "",
		Response:   content,
		Done:       done,
		DoneReason: doneReason,
	}

	return json.Marshal(event)
}

// writeErrorEvent emits Ollama's {"error":...} envelope as a single NDJSON line.
func writeErrorEvent(out io.Writer, msg string) error {
	payload, err := json.Marshal(ollamaError{Error: msg})
	if err != nil {
		return fmt.Errorf("gateway: marshal error: %w", err)
	}

	return writeLine(out, payload)
}

// writeLine writes a JSON payload followed by a newline.
func writeLine(out io.Writer, payload []byte) error {
	_, err := out.Write(append(payload, '\n'))
	if err != nil {
		return fmt.Errorf("gateway: write event: %w", err)
	}

	return nil
}

// sseData strips the "data: " prefix from a server-sent-events line; empty (and a
// trailing newline) yield "".
func sseData(line string) string {
	line = strings.TrimRight(line, "\r\n")
	if line == "" {
		return ""
	}

	const prefix = "data:"

	if strings.HasPrefix(line, prefix) {
		return strings.TrimSpace(line[len(prefix):])
	}

	return line
}

// providerMessage extracts a human-readable message from an OpenAI error body.
func providerMessage(resp *http.Response) string {
	if resp == nil {
		return "gateway: provider unavailable"
	}

	var parsed openAIChatResponse

	decodeErr := json.NewDecoder(resp.Body).Decode(&parsed)
	if decodeErr == nil && parsed.Error != nil && parsed.Error.Message != "" {
		return parsed.Error.Message
	}

	return "gateway: provider returned " + resp.Status
}
