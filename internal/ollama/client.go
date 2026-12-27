// Package ollama is a thin HTTP client for the local Ollama registry API (/api/tags). It is the single owner of
// model-registry fetching so the control plane and any future consumer share one implementation.
package ollama

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/YuriyVodyasov/llm-router/internal/tunnelfb"
)

// tagsTimeout bounds a /api/tags and /api/ps read; Ollama answers instantly, so a hung upstream must not block the
// periodic refresh loop.
const tagsTimeout = 5 * time.Second

// errBadTagsStatus marks a non-200 answer from Ollama /api/tags.
var errBadTagsStatus = errors.New("unexpected status")

// ollamaTagsResponse mirrors the subset of GET /api/tags we consume.
type ollamaTagsResponse struct {
	Models []struct {
		Name string `json:"name"`
		Size uint64 `json:"size"`
	} `json:"models"`
}

// Process mirrors one entry of GET /api/ps: a model kept resident in VRAM by Ollama. ExpiryAt is the keep-alive
// deadline (monotonic seconds since epoch); SizeVRAM is the resident footprint. A model with a future ExpiryAt is one
// the user is actively using.
type Process struct {
	Name     string
	SizeVRAM uint64
	ExpiryAt int64
}

// ollamaPSResponse mirrors the subset of GET /api/ps we consume.
type ollamaPSResponse struct {
	Processes []struct {
		Name     string `json:"name"`
		SizeVRAM uint64 `json:"size_vram"`
		ExpiryAt int64  `json:"expires_at"`
	} `json:"processes"`
}

// Models reads the model registry from an Ollama base URL's /api/tags and returns the (name, size) pairs. A non-200
// status or undecodable body is an error; an empty registry is a valid, empty result. A trailing slash on baseURL is
// tolerated.
func Models(ctx context.Context, baseURL string) ([]tunnelfb.ModelEntry, error) {
	tagsURL := strings.TrimSuffix(baseURL, "/") + "/api/tags"

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, tagsURL, http.NoBody)
	if err != nil {
		return nil, fmt.Errorf("build tags request: %w", err)
	}

	client := &http.Client{Timeout: tagsTimeout}

	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("get tags: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("get tags: %w: %d", errBadTagsStatus, resp.StatusCode)
	}

	var parsed ollamaTagsResponse

	decodeErr := json.NewDecoder(resp.Body).Decode(&parsed)
	if decodeErr != nil {
		return nil, fmt.Errorf("decode tags: %w", decodeErr)
	}

	models := make([]tunnelfb.ModelEntry, 0, len(parsed.Models))
	for _, m := range parsed.Models {
		models = append(models, tunnelfb.ModelEntry{Name: m.Name, Size: m.Size})
	}

	return models, nil
}

// Processes reads the list of models Ollama is keeping resident in VRAM from /api/ps. A non-200 status or undecodable
// body is an error; no loaded models is a valid, empty result. A trailing slash on baseURL is tolerated.
func Processes(ctx context.Context, baseURL string) ([]Process, error) {
	psURL := strings.TrimSuffix(baseURL, "/") + "/api/ps"

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, psURL, http.NoBody)
	if err != nil {
		return nil, fmt.Errorf("build ps request: %w", err)
	}

	client := &http.Client{Timeout: tagsTimeout}

	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("get ps: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("get ps: %w: %d", errBadTagsStatus, resp.StatusCode)
	}

	var parsed ollamaPSResponse

	decodeErr := json.NewDecoder(resp.Body).Decode(&parsed)
	if decodeErr != nil {
		return nil, fmt.Errorf("decode ps: %w", decodeErr)
	}

	processes := make([]Process, 0, len(parsed.Processes))
	for _, p := range parsed.Processes {
		processes = append(processes, Process{
			Name:     p.Name,
			SizeVRAM: p.SizeVRAM,
			ExpiryAt: p.ExpiryAt,
		})
	}

	return processes, nil
}
