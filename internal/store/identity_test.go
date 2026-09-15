package store

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestGetOrCreateIdentityAdoptsFingerprintOnce(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)

	first, err := st.GetOrCreateIdentity(ctx, "box", "")
	require.NoError(t, err)
	assert.Empty(t, first.Fingerprint)

	// Old database upgraded in place: fingerprint adopted, id untouched.
	second, err := st.GetOrCreateIdentity(ctx, "box", "fp-1")
	require.NoError(t, err)
	assert.Equal(t, first.ID, second.ID)
	assert.Equal(t, "fp-1", second.Fingerprint)

	// Same machine keeps the identity.
	third, err := st.GetOrCreateIdentity(ctx, "box", "fp-1")
	require.NoError(t, err)
	assert.Equal(t, first.ID, third.ID)
	assert.False(t, third.Rotated)
}

func TestGetOrCreateIdentityRotatesOnFingerprintMismatch(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)

	original, err := st.GetOrCreateIdentity(ctx, "box", "original-machine")
	require.NoError(t, err)

	cloned, err := st.GetOrCreateIdentity(ctx, "box", "cloned-machine")
	require.NoError(t, err)

	assert.True(t, cloned.Rotated, "fingerprint mismatch must rotate")
	assert.NotEqual(t, original.ID, cloned.ID)
	assert.Equal(t, "cloned-machine", cloned.Fingerprint)

	// The rotation persists: next boot on the clone stays stable.
	stable, err := st.GetOrCreateIdentity(ctx, "box", "cloned-machine")
	require.NoError(t, err)
	assert.Equal(t, cloned.ID, stable.ID)
	assert.False(t, stable.Rotated)
}

func TestRotateIdentityRegeneratesID(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)

	original, err := st.GetOrCreateIdentity(ctx, "box", "fp-a")
	require.NoError(t, err)

	rotated, err := st.RotateIdentity(ctx, "box", "fp-a")
	require.NoError(t, err)

	assert.NotEqual(t, original.ID, rotated.ID)

	reloaded, err := st.GetOrCreateIdentity(ctx, "box", "fp-a")
	require.NoError(t, err)
	assert.Equal(t, rotated.ID, reloaded.ID)
}
