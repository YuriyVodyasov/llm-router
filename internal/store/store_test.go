package store

import (
	"context"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/YuriyVodyasov/llm-router/pkg/closer"
)

func openTestStore(t *testing.T) *Store {
	t.Helper()

	st, err := Open(context.Background(), filepath.Join(t.TempDir(), "node.db"))
	require.NoError(t, err)

	t.Cleanup(func() { _ = st.Close(context.Background()) })

	return st
}

func TestIdentityCreatedOnceAndSurvivesRestart(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "node.db")

	ctx := context.Background()

	first, err := Open(ctx, path)
	require.NoError(t, err)

	created, err := first.GetOrCreateIdentity(ctx, "gpu-box", "")
	require.NoError(t, err)

	assert.NotEmpty(t, created.ID)
	assert.Equal(t, "gpu-box", created.Hostname)
	assert.WithinDuration(t, time.Now(), created.CreatedAt, time.Minute)

	// Simulate a restart: reopen the same file.
	require.NoError(t, first.Close(ctx))

	second, err := Open(ctx, path)
	require.NoError(t, err)
	defer second.Close(ctx)

	reloaded, err := second.GetOrCreateIdentity(ctx, "gpu-box", "")
	require.NoError(t, err)

	assert.Equal(t, created.ID, reloaded.ID, "id must be stable across restarts")
	assert.Equal(t, created.CreatedAt.UnixNano(), reloaded.CreatedAt.UnixNano())
}

func TestIdentityHostnameUpdateKeepsID(t *testing.T) {
	st := openTestStore(t)

	ctx := context.Background()

	created, err := st.GetOrCreateIdentity(ctx, "old-name", "")
	require.NoError(t, err)

	renamed, err := st.GetOrCreateIdentity(ctx, "new-name", "")
	require.NoError(t, err)

	assert.Equal(t, created.ID, renamed.ID)
	assert.Equal(t, "new-name", renamed.Hostname)

	same, err := st.GetOrCreateIdentity(ctx, "new-name", "")
	require.NoError(t, err)

	assert.Equal(t, "new-name", same.Hostname)
}

func TestIdentityUUIDIsV7AndTimeOrdered(t *testing.T) {
	st := openTestStore(t)

	ident, err := st.GetOrCreateIdentity(context.Background(), "h", "")
	require.NoError(t, err)

	assert.Regexp(t,
		`^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`,
		ident.ID,
		"must be a canonical UUID v7")

	// Top 48 bits carry Unix milliseconds per RFC 9562 §5.7 — they must
	// reflect the creation time.
	hex := strings.ReplaceAll(ident.ID, "-", "")

	ms, err := strconv.ParseInt(hex[:12], 16, 64)
	require.NoError(t, err)

	assert.WithinDuration(t, time.Now(), time.UnixMilli(ms), time.Minute,
		"UUID v7 timestamp must reflect creation time")
}

func TestSettingsPutGetAndBumpVersion(t *testing.T) {
	st := openTestStore(t)

	ctx := context.Background()

	_, found, err := st.GetSetting(ctx, "routing.mode")
	require.NoError(t, err)
	assert.False(t, found, "absent setting must not be found")

	first, err := st.PutSetting(ctx, "routing.mode", "cluster", "node-a")
	require.NoError(t, err)
	assert.Equal(t, uint64(1), first.Version)

	got, found, err := st.GetSetting(ctx, "routing.mode")
	require.NoError(t, err)
	require.True(t, found)
	assert.Equal(t, "cluster", got.Value)
	assert.Equal(t, uint64(1), got.Version)
	assert.Equal(t, "node-a", got.Writer)
	assert.False(t, got.UpdatedAt.IsZero())

	second, err := st.PutSetting(ctx, "routing.mode", "local-only", "node-a")
	require.NoError(t, err)
	assert.Equal(t, uint64(2), second.Version)
	assert.GreaterOrEqual(t, second.UpdatedAt, first.UpdatedAt)

	final, _, err := st.GetSetting(ctx, "routing.mode")
	require.NoError(t, err)
	assert.Equal(t, "local-only", final.Value)

	other, err := st.PutSetting(ctx, "routing.threshold", "70", "node-a")
	require.NoError(t, err)
	assert.Equal(t, uint64(1), other.Version, "versions are per-key")

	empty, err := st.PutSetting(ctx, "routing.note", "", "node-a")
	require.NoError(t, err)
	assert.Empty(t, empty.Value, "empty values are legal")
}

func TestSettingsListReturnsAllOrderedByKey(t *testing.T) {
	st := openTestStore(t)

	ctx := context.Background()

	for _, kv := range [][2]string{
		{"user_occupied", "true"},
		{"routing.mode", "cluster"},
		{"share_gpu", "yes"},
	} {
		_, err := st.PutSetting(ctx, kv[0], kv[1], "self")
		require.NoError(t, err)
	}

	list, err := st.Settings(ctx)
	require.NoError(t, err)

	require.Len(t, list, 3)

	keys := make([]string, 0, len(list))
	for _, setting := range list {
		keys = append(keys, setting.Key)
	}

	assert.Equal(t, []string{"routing.mode", "share_gpu", "user_occupied"}, keys,
		"snapshot must be ordered by key for deterministic announcements")
}

func TestStoreCloseIsIdempotent(t *testing.T) {
	dir := t.TempDir()

	ctx := context.Background()

	st, err := Open(ctx, filepath.Join(dir, "node.db"))
	require.NoError(t, err)

	require.NoError(t, st.Close(ctx))
	require.NoError(t, st.Close(ctx))
}

func TestStoreIntegratesWithCloser(t *testing.T) {
	dir := t.TempDir()

	st, err := Open(context.Background(), filepath.Join(dir, "node.db"))
	require.NoError(t, err)

	c := closer.New()
	c.Register("store", 5*time.Second, st.Close)

	require.NoError(t, c.CloseALL(context.Background()))

	_, _, err = st.GetSetting(context.Background(), "any.key")
	require.Error(t, err, "store must be unusable after CloseALL")
}

func TestStoreCloseWithCancelledContextStillCloses(t *testing.T) {
	dir := t.TempDir()

	ctx := context.Background()

	st, err := Open(ctx, filepath.Join(dir, "node.db"))
	require.NoError(t, err)

	canceled, cancel := context.WithCancel(context.Background())
	cancel()

	// A canceled context must not turn the close into an error: the WAL
	// checkpoint is best-effort and is skipped, but the close itself must
	// succeed.
	require.NoError(t, st.Close(canceled))
}
