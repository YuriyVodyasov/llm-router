package occupied

import (
	"context"
	"errors"
)

// MaxSource reports the highest utilization among its children, so a busy GPU
// engages an idle-CPU node and vice versa. Child errors never mask values.
type MaxSource struct {
	sources []Source
}

func NewMaxSource(sources ...Source) *MaxSource {
	return &MaxSource{sources: sources}
}

// Next returns the max across children with a reading this tick (warm-up skips
// don't contribute); an error is returned only when every child failed.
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
