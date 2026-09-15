package types

import (
	"fmt"
	"time"
)

type TimeDuration time.Duration

func (t *TimeDuration) UnmarshalText(text []byte) error {
	duration, err := time.ParseDuration(string(text))
	if err != nil {
		return fmt.Errorf("parse duration %q: %w", string(text), err)
	}

	*t = TimeDuration(duration)

	return nil
}

func (t TimeDuration) MarshalText() ([]byte, error) {
	return []byte(time.Duration(t).String()), nil
}

func (t TimeDuration) Duration() time.Duration {
	return time.Duration(t)
}
