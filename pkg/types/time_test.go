package types_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/YuriyVodyasov/llm-router/pkg/types"
)

func TestTimeDuration_UnmarshalText(t *testing.T) {
	var td types.TimeDuration

	require.NoError(t, td.UnmarshalText([]byte("1500ms")))
	require.Equal(t, 1500*time.Millisecond, td.Duration())

	td = types.TimeDuration(0)
	require.NoError(t, td.UnmarshalText([]byte("2h5s")))
	require.Equal(t, 2*time.Hour+5*time.Second, td.Duration())
}

func TestTimeDuration_UnmarshalText_RejectsGarbage(t *testing.T) {
	var td types.TimeDuration

	err := td.UnmarshalText([]byte("not-a-duration"))
	require.Error(t, err)
	require.Contains(t, err.Error(), "not-a-duration")
	require.Zero(t, td.Duration(), "a failed parse must not mutate the value")
}

func TestTimeDuration_MarshalRoundTrip(t *testing.T) {
	src := types.TimeDuration(90 * time.Second)

	text, err := src.MarshalText()
	require.NoError(t, err)

	var dst types.TimeDuration
	require.NoError(t, dst.UnmarshalText(text))
	require.Equal(t, src.Duration(), dst.Duration())
}
