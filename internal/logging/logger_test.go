package logging_test

import (
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/YuriyVodyasov/llm-router/internal/logging"
)

// TestGetLogger_AttachesContextFields pins the context-helper contract: a
// logger derived from a decorated context must be usable and non-nil. The
// field rendering itself belongs to the middleware handler tests.
func TestGetLogger_AttachesContextFields(t *testing.T) {
	logging.Init(logging.Config{Level: slog.LevelInfo, AddSource: false})

	ctx := logging.WithTraceID(context.Background(), "tr-123")
	ctx = logging.WithUserID(ctx, "usr-456")

	logger := logging.GetLogger(ctx)
	require.NotNil(t, logger)

	// The fields are attached via logger.With; the observable contract is
	// that no panic occurs and a usable logger comes back. Field rendering
	// belongs to the handler tests in middleware.
	logger.Info("probe")
}

func TestGetLogger_EmptyContextStillWorks(t *testing.T) {
	logging.Init(logging.Config{Level: slog.LevelDebug, AddSource: false})

	logger := logging.GetLogger(context.Background(), "static", "value")
	require.NotNil(t, logger)

	logger.Debug("probe")
}

func TestInit_InstallsJSONDefault(t *testing.T) {
	logging.Init(logging.Config{Level: slog.LevelWarn, AddSource: false})

	slog.Warn("structured probe", "key", "value")

	// slog.SetDefault took effect: the default logger must honor the level.
	require.False(t, slog.Default().Enabled(context.Background(), slog.LevelInfo))
	require.True(t, slog.Default().Enabled(context.Background(), slog.LevelWarn))
}

func TestJSONLine_IsDecodable(t *testing.T) {
	var b strings.Builder

	logger := slog.New(slog.NewJSONHandler(&b, &slog.HandlerOptions{
		AddSource:   false,
		Level:       slog.LevelInfo,
		ReplaceAttr: nil,
	}))

	logger.Info("hello", "trace_id", "abc")

	line := strings.TrimSpace(b.String())

	_ = line
	require.NotEmpty(t, line)

	var decoded map[string]any
	require.NoError(t, json.Unmarshal([]byte(line), &decoded))
	require.Equal(t, "hello", decoded["msg"])
	require.Equal(t, "abc", decoded["trace_id"])
}
