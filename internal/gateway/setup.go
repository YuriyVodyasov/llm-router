package gateway

import (
	"errors"
	"fmt"
	"sort"
	"strings"
)

// Setup is the resolved gateway configuration: the egress handler to branch to
// and the advertised model names the router should know about.
type Setup struct {
	Handler *Handler
	Models  []string
}

// errBadPairs marks a malformed model map.
var errBadPairs = errors.New("gateway models: expected ollama=provider pair")

// ErrBaseURLRequired is returned when -gateway is enabled without a base URL.
var ErrBaseURLRequired = errors.New("gateway requires a base URL")

// ParseModels parses "a=p,b=q" gateway model pairs into an ollama-name ->
// provider-model map. The pair separator is '=' (not ':') because Ollama model
// names carry a ':tag' that would make ':' ambiguous.
func ParseModels(value string) (map[string]string, error) {
	models := map[string]string{}

	if strings.TrimSpace(value) == "" {
		return models, nil
	}

	for pair := range strings.SplitSeq(value, ",") {
		pair = strings.TrimSpace(pair)
		if pair == "" {
			continue
		}

		ollama, provider, found := strings.Cut(pair, "=")
		if !found || strings.TrimSpace(ollama) == "" || strings.TrimSpace(provider) == "" {
			return nil, errBadPairs
		}

		models[strings.TrimSpace(ollama)] = strings.TrimSpace(provider)
	}

	return models, nil
}

// ModelNames returns the sorted ollama names of the gateway map.
func ModelNames(models map[string]string) []string {
	if len(models) == 0 {
		return nil
	}

	names := make([]string, 0, len(models))

	for name := range models {
		names = append(names, name)
	}

	sort.Strings(names)

	return names
}

// BuildSetup assembles the gateway when enabled, fail-fast on a missing base URL or key.
// When disabled it returns an empty Setup.
func BuildSetup(enabled bool, baseURL, modelsValue, apiKeyFile string) (Setup, error) {
	if !enabled {
		return Setup{}, nil //nolint:exhaustruct_v5 // gateway off, both fields zero
	}

	models, err := ParseModels(modelsValue)
	if err != nil {
		return Setup{}, fmt.Errorf("parse gateway models: %w", err)
	}

	cfg, err := NewConfig(baseURL, apiKeyFile, models)
	if err != nil {
		return Setup{}, fmt.Errorf("load gateway config: %w", err)
	}

	if cfg.BaseURL == "" {
		return Setup{}, ErrBaseURLRequired
	}

	handler, err := New(cfg)
	if err != nil {
		return Setup{}, fmt.Errorf("build gateway handler: %w", err)
	}

	return Setup{Handler: handler, Models: ModelNames(models)}, nil
}
