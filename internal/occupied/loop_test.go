package occupied

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/shirou/gopsutil/v4/cpu"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBusyPercent(t *testing.T) {
	cases := []struct {
		name string
		prev cpu.TimesStat
		cur  cpu.TimesStat
		want float64
	}{
		{
			name: "idle grows only, busy is zero",
			prev: cpu.TimesStat{Idle: 100},
			cur:  cpu.TimesStat{Idle: 200},
			want: 0,
		},
		{
			name: "fully busy: only non-idle grows",
			prev: cpu.TimesStat{User: 0, Idle: 100},
			cur:  cpu.TimesStat{User: 100, Idle: 100},
			want: 100,
		},
		{
			name: "half busy",
			prev: cpu.TimesStat{Idle: 100},
			cur:  cpu.TimesStat{User: 50, Idle: 150},
			want: 50,
		},
		{
			name: "no time elapsed reports zero",
			prev: cpu.TimesStat{Idle: 100},
			cur:  cpu.TimesStat{Idle: 100},
			want: 0,
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := busyPercent(c.prev, c.cur)

			assert.InDelta(t, c.want, got, 1e-9)
		})
	}
}

// fakeSource yields a controllable reading so loop timing does not depend on the
// real CPU. AlwaysOK returns (value, true, nil) on every call.
type fakeSource struct {
	value float64
	err   error
	calls int
}

func (f *fakeSource) Next(_ context.Context) (float64, bool, error) {
	f.calls++

	return f.value, true, f.err
}

// warmupSource returns (0, false, nil) on the first call, then a real value.
type warmupSource struct {
	warmed bool
	value  float64
	calls  int
}

func (f *warmupSource) Next(_ context.Context) (float64, bool, error) {
	f.calls++

	if !f.warmed {
		f.warmed = true

		return 0, false, nil
	}

	return f.value, true, nil
}

// skipSource always reports a missing reading (ok=false, no error) — a source
// that has no value this tick, as MaxSource does when every child skips.
type skipSource struct{}

func (s *skipSource) Next(_ context.Context) (float64, bool, error) {
	return 0, false, nil
}

func TestPollSkipsWarmupReading(t *testing.T) {
	d := New(occupiedTestConfig())
	src := &warmupSource{value: 95}

	poll(context.Background(), d, src, nil)

	assert.Equal(t, 0, d.count, "warm-up reading must not enter the window")
	assert.False(t, d.Occupied())
}

// TestPollSkipsMissingReading guards B6: a steady-state ok=false ("no reading
// this tick") must not be observed as 0, which would drag the average down and
// spuriously release occupation.
func TestPollSkipsMissingReading(t *testing.T) {
	d := New(occupiedTestConfig())
	src := &skipSource{}

	poll(context.Background(), d, src, nil)

	assert.Equal(t, 0, d.count, "a skipped reading must not enter the window")
	assert.False(t, d.Occupied())
}

func TestPollFeedsReading(t *testing.T) {
	d := New(occupiedTestConfig())
	src := &fakeSource{value: 50}

	poll(context.Background(), d, src, nil)

	assert.Equal(t, 1, d.count)
	assert.Equal(t, 1, src.calls)
}

func TestPollInvokesFlipCallback(t *testing.T) {
	d := New(occupiedTestConfig())
	src := &fakeSource{value: 95}

	flips := 0

	// The first poll opens aboveSince; the second, a tick later, satisfies the
	// sustain window and engages.
	poll(context.Background(), d, src, nil)

	time.Sleep(time.Microsecond)

	poll(context.Background(), d, src, func(occupied, _ bool) {
		flips++

		assert.True(t, occupied, "flip must report the new state")
	})

	require.Equal(t, 1, flips, "the engaging observation must flip once")
	assert.True(t, d.Occupied())
}

func TestPollErrorIsSwallowed(t *testing.T) {
	d := New(occupiedTestConfig())
	src := &fakeSource{err: errors.New("boom")}

	poll(context.Background(), d, src, nil)

	assert.Equal(t, 0, d.count, "a failed read must not enter the window")
}

// Sample runs the loop and reports the first flip; with a always-busy source it
// must report an occupied flip once the state machine engages.
func TestSampleEngagesViaLoop(t *testing.T) {
	d := New(occupiedTestConfig())
	src := &warmupSource{value: 95}

	flipCh := make(chan bool, 1)

	go func() {
		Sample(t.Context(), d, src, 10*time.Millisecond, func(occupied, _ bool) {
			if occupied {
				flipCh <- true
			}
		})
	}()

	select {
	case <-flipCh:
	// engaged as expected.
	case <-time.After(2 * time.Second):
		t.Fatal("expected an occupied flip within the deadline")
	}

	assert.True(t, d.Occupied())
}

// occupiedTestConfig makes engagement cheap: tiny window, low threshold, no
// sustain lag.
func occupiedTestConfig() Config {
	return Config{
		Window:     time.Second,
		Threshold:  70,
		Sustain:    time.Nanosecond,
		ReleaseGap: time.Nanosecond,
	}
}
