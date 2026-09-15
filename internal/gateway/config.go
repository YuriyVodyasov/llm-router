// Package gateway is the transport-independent seam a gateway node uses to turn
// inbound Ollama-style requests into calls to an OpenAI-compatible upstream and
// back out as Ollama NDJSON. Routing is unchanged — a gateway node is just
// another peer the router dials by id.
package gateway

import (
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"

	"github.com/YuriyVodyasov/llm-router/internal/tunnelfb"
)

// apiKeyEvent is the env var LoadKey falls back to when its file argument is empty.
const apiKeyEvent = "GATEWAY_API_KEY"

// errFileNotRead marks a failed read of the API-key file.
var errFileNotRead = errors.New("gateway: read api-key file")

// Config is one OpenAI-compatible gateway. ModelMap maps Ollama model names to
// provider models.
type Config struct {
	BaseURL  string
	APIKey   string
	ModelMap map[string]string
}

// NewConfig assembles a gateway config, resolving the API-key secret from
// keyFile or, when empty, from GATEWAY_API_KEY — never from argv.
func NewConfig(baseURL, keyFile string, models map[string]string) (*Config, error) {
	key, err := LoadKey(keyFile)
	if err != nil {
		return nil, err
	}

	return &Config{BaseURL: baseURL, APIKey: key, ModelMap: models}, nil
}

// ModelFor resolves an Ollama model name to its provider model; ok is false when
// the name is not mapped.
func (c *Config) ModelFor(name string) (string, bool) {
	if c == nil {
		return "", false
	}

	provider, ok := c.ModelMap[name]

	return provider, ok
}

// Models is the gateway node's advertised model registry, sorted stable for
// announcements.
func (c *Config) Models() []tunnelfb.ModelEntry {
	if c == nil || len(c.ModelMap) == 0 {
		return nil
	}

	names := make([]string, 0, len(c.ModelMap))

	for n := range c.ModelMap {
		names = append(names, n)
	}

	slices.Sort(names)

	entries := make([]tunnelfb.ModelEntry, 0, len(names))

	for _, n := range names {
		entries = append(entries, tunnelfb.ModelEntry{Name: n, Size: 0})
	}

	return entries
}

// LoadKey resolves the API-key secret from file (first line, CRLF/newline
// stripped) or, when file is empty, from GATEWAY_API_KEY. A missing file is an
// error; an absent env var yields an empty key.
func LoadKey(file string) (string, error) {
	if file == "" {
		return os.Getenv(apiKeyEvent), nil
	}

	data, err := os.ReadFile(file)
	if err != nil {
		return "", fmt.Errorf("%w: %w", errFileNotRead, err)
	}

	first, _, _ := strings.Cut(string(data), "\n")

	return strings.TrimSuffix(first, "\r"), nil
}
