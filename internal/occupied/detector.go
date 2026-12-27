// Package occupied decides whether this node is "occupied" by its user and
// should be skipped by cluster routing (docs/architecture.md). Two layers:
// the auto heuristic (sliding average above threshold for Sustain engages,
// ReleaseGap releases — hysteresis) and the manual toggle (overrides auto,
// persisted in settings). Utilization is read through a Source.
package occupied

import (
	"sync"
	"time"
)

// Defaults per docs/architecture.md (release hysteresis is not fixed there).
const (
	DefaultWindow    = 30 * time.Second
	DefaultThreshold = 70.0
	DefaultSustain   = 15 * time.Second
	DefaultRelease   = 45 * time.Second

	defaultSampleCapacity = 64 // window 30s at 2s sampling fits with headroom
)

// Config configures the detector; zero fields fall back to defaults.
type Config struct {
	Window     time.Duration
	Threshold  float64 // percent, engagement when strictly above
	Sustain    time.Duration
	ReleaseGap time.Duration
	SampleCap  int
}

func (c Config) window() time.Duration {
	if c.Window > 0 {
		return c.Window
	}

	return DefaultWindow
}

func (c Config) threshold() float64 {
	if c.Threshold > 0 {
		return c.Threshold
	}

	return DefaultThreshold
}

func (c Config) sustain() time.Duration {
	if c.Sustain > 0 {
		return c.Sustain
	}

	return DefaultSustain
}

func (c Config) releaseGap() time.Duration {
	if c.ReleaseGap > 0 {
		return c.ReleaseGap
	}

	return DefaultRelease
}

func (c Config) sampleCap() int {
	if c.SampleCap > 0 {
		return c.SampleCap
	}

	return defaultSampleCapacity
}

type sample struct {
	at    time.Time
	value float64
}

// Detector tracks utilization samples and the occupation state machine.
// Safe for concurrent use.
type Detector struct {
	mu sync.Mutex

	cfg Config

	// Ring buffer of utilization samples. cap() is fixed at cfg.sampleCap();
	// the newest sample sits at (head-1) mod cap and the oldest at
	// (head-count) mod cap. sum is the running sum over the valid samples so
	// the window average is O(1).
	samples []sample
	head    int
	count   int
	sum     float64

	aboveSince time.Time // zero while below the threshold
	belowSince time.Time // zero while above the threshold
	engaged    bool

	manual *bool // nil → auto layer rules
}

// New creates an idle detector.
func New(cfg Config) *Detector {
	//nolint:exhaustruct_v5 // mutex + zero-valued state machine fields are defaults
	return &Detector{
		cfg:     cfg,
		samples: make([]sample, cfg.sampleCap()),
	}
}

// SetManual installs or clears the manual override.
func (d *Detector) SetManual(occupied *bool) {
	d.mu.Lock()
	defer d.mu.Unlock()

	d.manual = occupied
}

// Manual returns the current override, nil when absent.
func (d *Detector) Manual() *bool {
	d.mu.Lock()
	defer d.mu.Unlock()

	if d.manual == nil {
		return nil
	}

	v := *d.manual

	return &v
}

// Occupied reports the effective state: manual wins over auto.
func (d *Detector) Occupied() bool {
	d.mu.Lock()
	defer d.mu.Unlock()

	if d.manual != nil {
		return *d.manual
	}

	return d.engaged
}

// Status reports both the effective state and whether a manual override is set.
type Status struct {
	Occupied bool `json:"occupied"`
	Manual   bool `json:"manual"`
}

func (d *Detector) Status() Status {
	d.mu.Lock()
	defer d.mu.Unlock()

	manual := d.manual != nil

	return Status{Occupied: d.effectiveLocked(), Manual: manual}
}

// Observe feeds one utilization sample (percent 0..100) and advances the
// state machine. Returns the effective state after the update.
func (d *Detector) Observe(value float64, now time.Time) bool {
	d.mu.Lock()
	defer d.mu.Unlock()

	d.pruneLocked(now)
	d.pushLocked(sample{at: now, value: value})

	above := d.averageLocked() > d.cfg.threshold()

	switch {
	case above && d.aboveSince.IsZero():
		d.aboveSince = now
		d.belowSince = time.Time{}
	case !above && d.belowSince.IsZero():
		d.belowSince = now
		d.aboveSince = time.Time{}
	}

	d.engaged = d.computeEngagedLocked(now)

	return d.effectiveLocked()
}

// effectiveLocked reports manual-over-auto without re-locking.
func (d *Detector) effectiveLocked() bool {
	if d.manual != nil {
		return *d.manual
	}

	return d.engaged
}

// computeEngagedLocked applies sustain/release hysteresis to the auto layer.
func (d *Detector) computeEngagedLocked(now time.Time) bool {
	if !d.aboveSince.IsZero() && now.Sub(d.aboveSince) >= d.cfg.sustain() {
		return true
	}

	if d.engaged && !d.belowSince.IsZero() && now.Sub(d.belowSince) >= d.cfg.releaseGap() {
		return false
	}

	return d.engaged
}

// pruneLocked drops samples that fell out of the window, subtracting each
// from the running sum. Sampling is monotonic, so only the front of the ring
// can be stale.
func (d *Detector) pruneLocked(now time.Time) {
	cutoff := now.Add(-d.cfg.window())

	for d.count > 0 {
		oldest := d.oldestLocked()

		if !oldest.at.Before(cutoff) {
			break
		}

		d.popOldestLocked()
	}
}

// pushLocked appends one sample, evicting the oldest when the ring is full.
func (d *Detector) pushLocked(sample sample) {
	if d.count == cap(d.samples) {
		d.popOldestLocked()
	}

	d.samples[d.head] = sample
	d.head = (d.head + 1) % cap(d.samples)
	d.count++
	d.sum += sample.value
}

// popOldestLocked removes the oldest valid sample from the sum.
func (d *Detector) popOldestLocked() {
	oldest := d.oldestLocked()
	d.count--
	d.sum -= oldest.value
}

// oldestLocked returns the oldest valid sample.
func (d *Detector) oldestLocked() sample {
	return d.samples[(d.head-d.count+cap(d.samples))%cap(d.samples)]
}

// averageLocked reports the window average from the running sum.
func (d *Detector) averageLocked() float64 {
	if d.count == 0 {
		return 0
	}

	return d.sum / float64(d.count)
}
