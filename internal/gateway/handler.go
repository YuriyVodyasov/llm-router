package gateway

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"time"
)

// providerResponseTimeout bounds waiting for the provider's response headers. A legitimate cold start may be slow, but
// a hung provider must not hold a tunneled stream open indefinitely.
const providerResponseTimeout = 2 * time.Minute

// providerTransportTune fixes the idle-concurrency of the provider dial pool.
const (
	providerMaxIdleConns        = 8
	providerMaxIdleConnsPerHost = 8
	providerIdleConnTimeout     = 90 * time.Second
)

// errNilConfig and errEmptyBaseURL mark a misconfigured gateway at construction.
var (
	errNilConfig    = errors.New("gateway: nil config")
	errEmptyBaseURL = errors.New("gateway: empty base url")
)

// Handler is the egress-facing gateway: it turns one tunneled Ollama /api/generate or /api/chat request into an
// OpenAI-compatible call and returns the answer as an Ollama NDJSON reader. It is transport-independent, so the egress
// role can branch to it without the gateway knowing about QUIC.
type Handler struct {
	cfg    *Config
	client *http.Client
}

// New returns a handler ready for the egress role to branch to. A nil config or empty base URL is an error, so the
// composition root fails fast at startup.
func New(cfg *Config) (*Handler, error) {
	if cfg == nil {
		return nil, errNilConfig
	}

	if cfg.BaseURL == "" {
		return nil, errEmptyBaseURL
	}

	client := &http.Client{
		Transport: &http.Transport{
			ResponseHeaderTimeout: providerResponseTimeout,
			MaxIdleConns:          providerMaxIdleConns,
			IdleConnTimeout:       providerIdleConnTimeout,
			MaxIdleConnsPerHost:   providerMaxIdleConnsPerHost,
		},
	}

	return &Handler{cfg: cfg, client: client}, nil
}

// Do handles one tunneled Ollama request, calling the OpenAI-compatible provider and translating the answer to Ollama
// NDJSON. On success it returns a reader over the translated body; on any failure it returns a reader over Ollama's
// {"error":...} envelope so the client sees a well-formed Ollama response, never a transport-level break.
func (h *Handler) Do(ctx context.Context, method, path string, body io.Reader) (io.ReadCloser, error) {
	var buf bytes.Buffer

	if method != http.MethodPost {
		return &errorReader{&buf}, writeErrorEvent(&buf, "gateway: only POST is supported")
	}

	req, err := parseOllamaRequest(body)
	if err != nil {
		return &errorReader{&buf}, writeErrorEvent(&buf, err.Error())
	}

	httpReq, err := buildOpenAIRequest(ctx, h.cfg, req, req.streaming())
	if err != nil {
		return &errorReader{&buf}, writeErrorEvent(&buf, err.Error())
	}

	resp, err := h.client.Do(httpReq)
	if err != nil {
		return &errorReader{&buf}, writeErrorEvent(&buf, err.Error())
	}

	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		msg := providerMessage(resp)
		slog.Warn("gateway: provider non-200", "status", resp.StatusCode, "message", msg)

		return &errorReader{&buf}, writeErrorEvent(&buf, msg)
	}

	if req.streaming() {
		err := writeStreamedResponse(&buf, req.Model, path, resp.Body)
		if err != nil {
			return &errorReader{&buf}, writeErrorEvent(&buf, err.Error())
		}
	} else {
		err := writeNonStreamedResponse(&buf, req.Model, path, resp.Body)
		if err != nil {
			return &errorReader{&buf}, writeErrorEvent(&buf, err.Error())
		}
	}

	return &errorReader{&buf}, nil
}

// errorReader is an io.ReadCloser over a finished buffer: the gateway never streams the provider response directly, it
// translates then hands back the buffer.
type errorReader struct {
	*bytes.Buffer
}

func (e *errorReader) Close() error { return nil }
