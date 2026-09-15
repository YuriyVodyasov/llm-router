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

// providerResponseTimeout bounds waiting for the provider's response headers.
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

// Handler turns one tunneled Ollama request into an OpenAI-compatible call and
// returns the answer as an Ollama NDJSON reader. Transport-independent: the
// egress role branches to it without the gateway knowing about QUIC.
type Handler struct {
	cfg    *Config
	client *http.Client
}

// New returns a handler for the egress role to branch to; a nil config or
// empty base URL fails fast at startup.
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

// Do handles one tunneled Ollama request and translates the provider answer to
// Ollama NDJSON. On any failure it returns a reader over Ollama's {"error":...}
// envelope, never a transport-level break.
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

// errorReader is an io.ReadCloser over the finished translated buffer.
type errorReader struct {
	*bytes.Buffer
}

func (e *errorReader) Close() error { return nil }
