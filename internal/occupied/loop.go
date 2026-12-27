package occupied

import (
	"context"
	"log/slog"
	"time"
)

// defaultSampleInterval is the auto-occupation sampling cadence.
const defaultSampleInterval = 2 * time.Second

// flipHandler reports each effective-state transition (occupied + auto flag).
type flipHandler func(occupied, auto bool)

// Sample reads utilization from src on a timer and feeds the detector,
// invoking flip each time the effective occupied state changes. The loop
// returns when ctx is canceled.
func Sample(ctx context.Context, detector *Detector, src Source, interval time.Duration, flip flipHandler) {
	if interval <= 0 {
		interval = defaultSampleInterval
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	poll(ctx, detector, src, flip)

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			poll(ctx, detector, src, flip)
		}
	}
}

// poll performs one read+observe. A skipped reading (ok=false — the source has
// no value this tick, warm-up or otherwise) leaves the window untouched.
func poll(ctx context.Context, detector *Detector, src Source, flip flipHandler) {
	value, ok, err := src.Next(ctx)
	if err != nil {
		slog.Warn("occupied: utilization sample", "error", err)

		return
	}

	if !ok {
		return
	}

	previous := detector.Occupied()

	newState := detector.Observe(value, time.Now())
	if newState != previous {
		slog.Info("occupied: user_occupied changed", "previous", previous, "new", newState)

		if flip != nil {
			flip(newState, detector.Manual() == nil)
		}
	}
}
