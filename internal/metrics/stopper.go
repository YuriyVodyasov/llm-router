package metrics

import (
	"context"
	"errors"
	"log/slog"
)

// ErrStopTimeout is returned when the metrics server does not drain within its
// closer budget.
var ErrStopTimeout = errors.New("metrics did not stop in time")

// ServeWithStopper serves /metrics until ctx is canceled; the returned stopper
// cancels and awaits the drained server (for the shutdown closer).
func ServeWithStopper(ctx context.Context, addr string, cancel context.CancelFunc) func(context.Context) error {
	served := make(chan struct{})

	go func() {
		defer close(served)

		err := Serve(ctx, addr)
		if err != nil {
			slog.Warn("metrics server", "error", err)
		}
	}()

	return func(stopCtx context.Context) error {
		cancel()

		select {
		case <-served:
			return nil
		case <-stopCtx.Done():
			return ErrStopTimeout
		}
	}
}
