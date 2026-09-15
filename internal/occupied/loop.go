package occupied

import (
	"context"
	"log/slog"
	"time"
)

const defaultSampleInterval = 2 * time.Second

type flipHandler func(occupied, auto bool)

// Sample feeds the detector from src on a timer, invoking flip on each
// effective-state change.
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

// poll performs one read+observe. A skipped reading (ok=false, e.g. warm-up)
// leaves the window untouched, so the detector keeps its last good reading.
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
