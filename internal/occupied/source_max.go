package occupied

import (
	"context"
	"errors"
)

// MaxSource reports the highest utilization among its children, so a busy
// GPU occupies an idle-CPU node and vice versa (the CPU+GPU heuristic from
// docs/roadmap.md). Child errors never mask values from the others.
type MaxSource struct {
	sources []Source
}

// NewMaxSource combines the given sources into one.
func NewMaxSource(sources ...Source) *MaxSource {
	return &MaxSource{sources: sources}
}

// Next returns the maximum across children that produced a reading this tick;
// children skipping their warm-up simply do not contribute yet. An error is
// returned only when every child failed.
func (m *MaxSource) Next(ctx context.Context) (float64, bool, error) {
	var (
		best  float64
		found bool
		errs  []error
	)

	for _, src := range m.sources {
		value, ok, err := src.Next(ctx)
		if err != nil {
			errs = append(errs, err)
		}

		if !ok {
			continue
		}

		found = true
		best = max(best, value)
	}

	if !found && len(errs) > 0 {
		return 0, false, errors.Join(errs...)
	}

	return best, found, nil
}

var _ Source = (*MaxSource)(nil)
