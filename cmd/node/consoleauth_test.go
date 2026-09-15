package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// passwordFileMode keeps the console password file private to its owner.
const passwordFileMode = 0o600

// writePasswordFile drops content into a temp file and returns its path.
func writePasswordFile(t *testing.T, content string) string {
	t.Helper()

	path := filepath.Join(t.TempDir(), "pass")
	require.NoError(t, os.WriteFile(path, []byte(content), passwordFileMode))

	return path
}

func TestReadConsolePasswordFromFile(t *testing.T) {
	t.Setenv("CONSOLE_PASSWORD", "env-secret-should-not-win")

	assert.Equal(t, "s3cret", readConsolePassword(writePasswordFile(t, "s3cret\n")))
}

func TestReadConsolePasswordStripsOnlyFirstLine(t *testing.T) {
	file := writePasswordFile(t, "first-line-password\nsecond-line\n")

	assert.Equal(t, "first-line-password", readConsolePassword(file))
}

func TestReadConsolePasswordStripsTrailingCRLF(t *testing.T) {
	file := writePasswordFile(t, "crlf-password\r\nother\n")

	assert.Equal(t, "crlf-password", readConsolePassword(file))
}

func TestReadConsolePasswordFallsBackToEnv(t *testing.T) {
	t.Setenv("CONSOLE_PASSWORD", "env-secret")

	assert.Equal(t, "env-secret", readConsolePassword(""))
}
