package console_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/YuriyVodyasov/llm-router/internal/console"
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

func TestReadPasswordFromFile(t *testing.T) {
	t.Setenv("CONSOLE_PASSWORD", "env-secret-should-not-win")

	got, err := console.ReadPassword(writePasswordFile(t, "s3cret\n"))

	require.NoError(t, err)
	assert.Equal(t, "s3cret", got)
}

func TestReadPasswordStripsOnlyFirstLine(t *testing.T) {
	file := writePasswordFile(t, "first-line-password\nsecond-line\n")

	got, err := console.ReadPassword(file)

	require.NoError(t, err)
	assert.Equal(t, "first-line-password", got)
}

func TestReadPasswordStripsTrailingCRLF(t *testing.T) {
	file := writePasswordFile(t, "crlf-password\r\nother\n")

	got, err := console.ReadPassword(file)

	require.NoError(t, err)
	assert.Equal(t, "crlf-password", got)
}

func TestReadPasswordFallsBackToEnv(t *testing.T) {
	t.Setenv("CONSOLE_PASSWORD", "env-secret")

	got, err := console.ReadPassword("")

	require.NoError(t, err)
	assert.Equal(t, "env-secret", got)
}

func TestReadPasswordReadError(t *testing.T) {
	_, err := console.ReadPassword(filepath.Join(t.TempDir(), "missing"))

	require.Error(t, err)
}

func TestSecurityDisabled(t *testing.T) {
	auth, cert, key, err := console.Security("", "", "", "")

	require.NoError(t, err)
	require.Nil(t, auth)
	require.Empty(t, cert)
	require.Empty(t, key)
}

func TestSecurityCertWithoutKey(t *testing.T) {
	_, _, _, err := console.Security("", "", "cert.pem", "")

	require.ErrorIs(t, err, console.ErrCertKeyMismatch)
}

func TestSecurityAuthWithoutPassword(t *testing.T) {
	t.Setenv("CONSOLE_PASSWORD", "")

	_, _, _, err := console.Security("admin", "", "", "")

	require.ErrorIs(t, err, console.ErrAuthWithoutPassword)
}

func TestSecurityAuthWithPassword(t *testing.T) {
	file := writePasswordFile(t, "hunter2\n")

	auth, cert, key, err := console.Security("admin", file, "", "")

	require.NoError(t, err)
	require.NotNil(t, auth)
	require.Equal(t, "admin", auth.Username)
	require.Equal(t, "hunter2", auth.Password)
	require.Empty(t, cert)
	require.Empty(t, key)
}

func TestSecurityTLSPair(t *testing.T) {
	file := writePasswordFile(t, "hunter2\n")

	auth, cert, key, err := console.Security("admin", file, "cert.pem", "key.pem")

	require.NoError(t, err)
	require.NotNil(t, auth)
	require.Equal(t, "cert.pem", cert)
	require.Equal(t, "key.pem", key)
}
