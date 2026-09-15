package version_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/YuriyVodyasov/llm-router/pkg/version"
)

// Without ldflags injection every field is empty but the constructor must
// still produce a usable value with a stable String form.
func TestNew_DefaultsAreEmptyButUsable(t *testing.T) {
	v := version.New()
	require.NotNil(t, v)
	require.Contains(t, v.String(), "name: ")
}

func TestString_FormatIsStable(t *testing.T) {
	v := version.Version{
		Name:   "llm-router",
		Ver:    "master",
		Commit: "abc1234",
		Date:   "2026-08-24T00:00:00Z",
		Dirty:  "clean",
	}

	require.Equal(
		t,
		"name: llm-router, version: master, commit: abc1234, build date: 2026-08-24T00:00:00Z, dirty: clean",
		v.String(),
	)
}
