package occupied

import (
	"testing"
	"time"
)

func base() time.Time {
	return time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
}

// fastConfig makes timelines hand-computable: 1s sampling.
func fastConfig() Config {
	return Config{
		Window:     8 * time.Second,
		Threshold:  70,
		Sustain:    4 * time.Second,
		ReleaseGap: 6 * time.Second,
	}
}

func TestEngagesAfterSustainAboveThreshold(t *testing.T) {
	d := New(fastConfig())

	start := base()

	// Idle phase keeps the average below the threshold.
	for i := range 6 {
		assertOccupied(t, d, start.Add(time.Duration(i)*time.Second), false, 50)
	}

	// Load ramps in; the 8s average first exceeds 70 strictly at t=10
	// (t=9 sits exactly on 70), so aboveSince = t=10. Engagement still lags
	// by the 4s sustain through t=13.
	for sec := 6; sec <= 13; sec++ {
		assertOccupied(t, d, start.Add(time.Duration(sec)*time.Second), false, 95)
	}

	// aboveSince = t=10; sustain 4s engages at t=14.
	assertOccupied(t, d, start.Add(14*time.Second), true, 95)
}

func TestReleasesAfterHysteresisBelowThreshold(t *testing.T) {
	d := New(fastConfig())

	start := base()

	// Dense 100% samples: aboveSince = t0, engage at t0+sustain.
	for i := range 5 {
		assertOccupied(t, d, start.Add(time.Duration(i)*time.Second), i >= 4, 100)
	}

	// Drop to zero: the average stays above 70 until t=6, so belowSince = t=7;
	// engagement persists through the release gap...
	for sec := 5; sec <= 12; sec++ {
		assertOccupied(t, d, start.Add(time.Duration(sec)*time.Second), true, 0)
	}

	// ...and releases once belowSince t=7 ages past the 6s gap at t=13.
	assertOccupied(t, d, start.Add(13*time.Second), false, 0)
}

func TestWindowAverageDropsOldSamples(t *testing.T) {
	d := New(Config{Window: 6 * time.Second})
	start := base()

	for i := range 3 {
		assertOccupied(t, d, start.Add(time.Duration(i)*time.Second), false, 100)
	}

	// Silence long enough for every sample to leave the window.
	assertOccupied(t, d, start.Add(20*time.Second), false, 0)

	if got := d.count; got != 1 {
		t.Fatalf("only the fresh sample must remain, left %d", got)
	}
}

func TestRingBufferEvictsOldestOnOverflow(t *testing.T) {
	// Window is huge so nothing prunes by time; only ring capacity matters.
	d := New(Config{Window: 1000 * time.Second, SampleCap: 4})
	start := base()

	for i := range 5 {
		val := 100.0
		if i == 4 {
			val = 0
		}

		d.Observe(val, start.Add(time.Duration(i)*time.Second))
	}

	// Feeding 5 samples into a cap-4 ring evicts t=0: retained t=1..t=4 are
	// 100,100,100,0 → running-sum average 75, count pinned at 4.
	if got := d.count; got != 4 {
		t.Fatalf("count after overflow = %d, want 4", got)
	}

	if got := d.averageLocked(); got != 75 {
		t.Fatalf("average after overflow = %v, want 75", got)
	}
}

func TestManualOverridesBothWays(t *testing.T) {
	d := New(Config{})
	start := base()

	yes := true
	no := false

	// Force-occupy despite idle machine.
	d.SetManual(&yes)

	assertOccupied(t, d, start, true, 0)

	// Observations must not lift the manual override.
	assertOccupied(t, d, start.Add(time.Minute), true, 0)

	// Force-free despite busy machine.
	d.SetManual(&no)

	assertOccupied(t, d, start.Add(2*time.Minute), false, 100)

	// Clearing returns control to the auto layer (idle → free).
	d.SetManual(nil)

	assertOccupied(t, d, start.Add(3*time.Minute), false, 0)
}

func TestManualTrueBeatsAutoEvenWhenEngaged(t *testing.T) {
	d := New(fastConfig())

	start := base()

	for i := range 5 {
		assertOccupied(t, d, start.Add(time.Duration(i)*time.Second), i >= 4, 100)
	}

	no := false
	d.SetManual(&no)

	assertOccupied(t, d, start.Add(6*time.Second), false, 100)
}

func assertOccupied(t *testing.T, d *Detector, at time.Time, want bool, value float64) {
	t.Helper()

	got := d.Observe(value, at)
	if got != want {
		t.Fatalf("at %s value %.0f: occupied = %v, want %v", at.Format(time.RFC3339), value, got, want)
	}
}
