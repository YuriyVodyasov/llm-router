package occupied

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// stubSource returns canned values; a non-nil error is reported every call.
type stubSource struct {
	value float64
	ok    bool
	err   error
}

func (s *stubSource) Next(context.Context) (float64, bool, error) {
	return s.value, s.ok, s.err
}

func TestMaxSourcePicksHighestReading(t *testing.T) {
	src := NewMaxSource(
		&stubSource{value: 12, ok: true},
		&stubSource{value: 88, ok: true},
		&stubSource{value: 50, ok: true},
	)

	value, ok, err := src.Next(t.Context())

	require.NoError(t, err)
	assert.True(t, ok)
	assert.InDelta(t, 88, value, 0.001)
}

func TestMaxSourceSkipsWarmupChildren(t *testing.T) {
	src := NewMaxSource(
		&stubSource{value: 0, ok: false}, // CPU warm-up tick
		&stubSource{value: 64, ok: true}, // GPU already reports
	)

	value, ok, err := src.Next(t.Context())

	require.NoError(t, err)
	assert.True(t, ok)
	assert.InDelta(t, 64, value, 0.001)
}

func TestMaxSourceAllWarmupReportsNotOK(t *testing.T) {
	src := NewMaxSource(&stubSource{}, &stubSource{})

	value, ok, err := src.Next(t.Context())

	require.NoError(t, err)
	assert.False(t, ok, "no child produced a reading this tick")
	assert.Zero(t, value)
}

func TestMaxSourceErrorNeverMasksWorkingChildren(t *testing.T) {
	src := NewMaxSource(
		&stubSource{err: errors.New("sysfs gone")},
		&stubSource{value: 71, ok: true},
	)

	value, ok, err := src.Next(t.Context())

	require.NoError(t, err, "a failing child must not mask working ones")
	assert.True(t, ok)
	assert.InDelta(t, 71, value, 0.001)
}

func TestMaxSourceReturnsJoinedErrorOnlyWhenAllFail(t *testing.T) {
	src := NewMaxSource(
		&stubSource{err: errors.New("cpu failed")},
		&stubSource{err: errors.New("gpu failed")},
	)

	_, ok, err := src.Next(t.Context())

	assert.False(t, ok)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "cpu failed")
	assert.Contains(t, err.Error(), "gpu failed")
}
