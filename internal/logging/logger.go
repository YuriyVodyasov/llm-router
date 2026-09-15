package logging

import (
	"context"
	"log/slog"
	"os"
)

type contextKey string

const (
	traceIDKey contextKey = "trace_id"
	userIDKey  contextKey = "user_id"
)

func Init(cfg Config) *slog.Logger {
	handler := slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		AddSource:   cfg.AddSource,
		Level:       cfg.Level,
		ReplaceAttr: nil,
	})

	logger := slog.New(handler)

	slog.SetDefault(logger)

	return logger
}

func WithTraceID(ctx context.Context, traceID string) context.Context {
	return context.WithValue(ctx, traceIDKey, traceID)
}

func WithUserID(ctx context.Context, userID string) context.Context {
	return context.WithValue(ctx, userIDKey, userID)
}

func GetLogger(ctx context.Context, fields ...any) *slog.Logger {
	logger := slog.Default()

	if traceID := ctx.Value(traceIDKey); traceID != nil {
		fields = append(fields, traceIDKey, traceID)
	}

	if userID := ctx.Value(userIDKey); userID != nil {
		fields = append(fields, userIDKey, userID)
	}

	return logger.With(fields...)
}
