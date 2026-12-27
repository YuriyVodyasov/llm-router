package logging

import (
	"log/slog"
	"strings"
)

// ParseLevel maps a -log-level flag value to a slog.Level; unknown values
// fall back to Info, mirroring the flag default.
func ParseLevel(name string) slog.Level {
	switch strings.ToLower(name) {
	case "debug":
		return slog.LevelDebug
	case "warn":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}
