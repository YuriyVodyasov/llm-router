package gateway

import (
	"os"
	"path/filepath"
	"sort"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/YuriyVodyasov/llm-router/internal/tunnelfb"
)

func writeKeyFile(t *testing.T, content string) string {
	t.Helper()

	dir := t.TempDir()

	path := filepath.Join(dir, "key")

	require.NoError(t, os.WriteFile(path, []byte(content), 0o600))

	return path
}

func TestLoadKeyFromFile(t *testing.T) {
	tests := []struct {
		name    string
		content string
		want    string
	}{
		{name: "plain", content: "abc123\n", want: "abc123"},
		{name: "no newline", content: "abc123", want: "abc123"},
		{name: "crlf", content: "abc123\r\nrest\n", want: "abc123"},
		{name: "first line only", content: "first\nsecond\n", want: "first"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			path := writeKeyFile(t, tc.content)

			got, err := LoadKey(path)
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestLoadKeyFromFileMissing(t *testing.T) {
	_, err := LoadKey("/no/such/key-file")

	assert.Error(t, err)
}

func TestLoadKeyFromEnv(t *testing.T) {
	t.Setenv(apiKeyEvent, "from-env")

	got, err := LoadKey("")
	require.NoError(t, err)
	assert.Equal(t, "from-env", got)
}

func TestLoadKeyEmptyEnv(t *testing.T) {
	t.Setenv(apiKeyEvent, "")

	got, err := LoadKey("")
	require.NoError(t, err)
	assert.Empty(t, got)
}

func TestNewConfigResolvesKeyFromEnv(t *testing.T) {
	t.Setenv(apiKeyEvent, "sk-env")

	cfg, err := NewConfig("https://api.example.com", "", map[string]string{"llama3.2": "llama3.1"})
	require.NoError(t, err)
	assert.Equal(t, "https://api.example.com", cfg.BaseURL)
	assert.Equal(t, "sk-env", cfg.APIKey)
}

func TestNewConfigResolvesKeyFromFile(t *testing.T) {
	path := writeKeyFile(t, "sk-file\n")

	cfg, err := NewConfig("https://api.example.com", path, nil)
	require.NoError(t, err)
	assert.Equal(t, "sk-file", cfg.APIKey)
}

func TestNewConfigPropagatesFileReadError(t *testing.T) {
	_, err := NewConfig("https://api.example.com", "/no/such/key", nil)

	assert.Error(t, err)
}

func TestModelFor(t *testing.T) {
	cfg := &Config{ModelMap: map[string]string{"llama3.2:70b": "llama3.1", "tinyllama": "llama-1b"}}

	provider, ok := cfg.ModelFor("llama3.2:70b")
	assert.True(t, ok)
	assert.Equal(t, "llama3.1", provider)

	_, ok = cfg.ModelFor("nonexistent")
	assert.False(t, ok)
}

func TestModelForNilConfig(t *testing.T) {
	var cfg *Config

	_, ok := cfg.ModelFor("anything")

	assert.False(t, ok)
}

func TestModelsRegistry(t *testing.T) {
	cfg := &Config{ModelMap: map[string]string{
		"tinyllama":    "llama-1b",
		"llama3.2:70b": "llama3.1",
		"qwen2.5:14b":  "Qwen/Qwen2.5-14B",
	}}

	got := cfg.Models()

	require.Len(t, got, 3)

	assert.Equal(t, []tunnelfb.ModelEntry{
		{Name: "llama3.2:70b", Size: 0},
		{Name: "qwen2.5:14b", Size: 0},
		{Name: "tinyllama", Size: 0},
	}, got)
}

func TestModelsEmpty(t *testing.T) {
	var cfg *Config

	assert.Empty(t, cfg.Models())
}

func TestModelsSorted(t *testing.T) {
	cfg := &Config{ModelMap: map[string]string{
		"z-model": "z", "a-model": "a", "m-model": "m",
	}}

	got := cfg.Models()

	names := make([]string, 0, len(got))

	for _, m := range got {
		names = append(names, m.Name)
	}

	assert.True(t, sort.SliceIsSorted(names, func(i, j int) bool { return names[i] < names[j] }))
}
