package logging

import "log/slog"

type Config struct {
	Level     slog.Level `yaml:"level"`
	AddSource bool       `yaml:"add_source"`
}
