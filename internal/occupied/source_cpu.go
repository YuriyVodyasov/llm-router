package occupied

import (
	"context"

	"github.com/shirou/gopsutil/v4/cpu"
)

// Source supplies one utilization reading (percent, 0..100) per call. A nil
// reading means "no value yet"; callers skip it.
type Source interface {
	Next(ctx context.Context) (float64, bool, error)
}

// busyScale converts a busy share into a percentage.
const busyScale = 100.0

// CPUTimesource derives utilization from the aggregate CPU busy share, which
// the kernel averages over the gap between two reads. GPU is best-effort:
// gopsutil has no cross-platform GPU reader, so GPU stays 0 until a per-driver
// source is added; CPU alone drives the auto heuristic today.
type CPUTimesource struct {
	last *cpu.TimesStat
}

// NewCPU returns a fresh CPU sampler. Its first Next call is a warm-up that
// records the baseline and yields no reading.
func NewCPU() *CPUTimesource {
	//nolint:exhaustruct_v5 // unexported baseline is zero-valued
	return &CPUTimesource{}
}

func (s *CPUTimesource) Next(_ context.Context) (float64, bool, error) {
	times, err := cpu.Times(false)
	if err != nil {
		return 0, false, err
	}

	current := times[0]

	if s.last == nil {
		s.last = &current

		return 0, false, nil // warm-up: no baseline to diff against yet
	}

	percent := busyPercent(*s.last, current)
	s.last = &current

	return percent, true, nil
}

// busyPercent returns the CPU busy share (0..100) over the gap between two
// kernel time samples: 100 · (1 − Δidle/Δtotal).
func busyPercent(prev, cur cpu.TimesStat) float64 {
	prevTotal := total(prev)
	curTotal := total(cur)

	elapsed := curTotal - prevTotal
	if elapsed <= 0 {
		return 0
	}

	idleDelta := idle(cur) - idle(prev)
	if idleDelta < 0 {
		idleDelta = 0
	}

	return (elapsed - idleDelta) / elapsed * busyScale
}

func total(t cpu.TimesStat) float64 {
	return t.User + t.System + t.Nice + t.Idle + t.Iowait + t.Irq + t.Softirq + t.Steal + t.Guest + t.GuestNice
}

func idle(t cpu.TimesStat) float64 {
	return t.Idle + t.Iowait
}
