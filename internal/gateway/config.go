// Package gateway is the transport-independent seam a gateway node uses to turn
// inbound Ollama-style requests into calls to an OpenAI-compatible upstream and
// back out as Ollama NDJSON. It owns the provider config, the API-key secret
// (always via env or *_FILE, never argv, never a log line) and the
// ollama-name -> provider-model map. The egress role branches to it (ADR-003);
// routing itself is unchanged.
package gateway

import (
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"

	"github.com/YuriyVodyasov/llm-router/internal/tunnelfb"
)

// apiKeyEvent is the env var LoadKey falls back to when its file argument is
// empty.
const apiKeyEvent = "GATEWAY_API_KEY"

// errFileNotRead marks a failed read of the API-key file.
var errFileNotRead = errors.New("gateway: read api-key file")

// Config is one OpenAI-compatible gateway. ModelMap maps an Ollama model name to
// the provider model to use (e.g. "llama3.2:70b" -> "llama3.1"); it is the
// single owner of that mapping, shared by the router-facing registry (Models)
// and the per-request resolution (ModelFor).
type Config struct {
	BaseURL  string
	APIKey   string
	ModelMap map[string]string
}

// NewConfig assembles a gateway config, resolving the API-key secret through
// keyFile (its first line, CRLF/newline stripped) or, when keyFile is empty,
// via the apiKeyEvent env var — so the secret never sits in argv.
func NewConfig(baseURL, keyFile string, models map[string]string) (*Config, error) {
	key, err := LoadKey(keyFile)
	if err != nil {
		return nil, err
	}

	return &Config{BaseURL: baseURL, APIKey: key, ModelMap: models}, nil
}

// ModelFor resolves an Ollama model name to its provider model. ok is false when
// the name is not mapped, leaving the gateway to treat it as a miss.
func (c *Config) ModelFor(name string) (string, bool) {
	if c == nil {
		return "", false
	}

	provider, ok := c.ModelMap[name]

	return provider, ok
}

// Models is the gateway node's advertised model registry: one entry per mapped
// name, sorted for a stable NodeState announcement. Size is zero (unknown at the
// gateway, an honest "no signal" rather than a constant-zero bug).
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

// LoadKey resolves the provider API-key secret from file (its first line, CRLF
// and a trailing newline stripped) or, when file is empty, from the apiKeyEvent
// env var, mirroring the console password loader. A missing or unreadable file
// is an error; an absent env var yields an empty key (whether a key is required
// is the composition layer's policy, not this loader's).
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
