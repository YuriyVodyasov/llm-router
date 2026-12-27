package llmstat

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestSampleDelegatesToRunProbe(t *testing.T) {
	orig := runProbe
	t.Cleanup(func() { runProbe = orig })

	// Inject the probe: the Linux default reads this host's /proc and would
	// find whatever llama-server the machine is running right now.
	want := Snapshot{SlotsBusy: 1, SlotsTotal: 2, VRAMUsedMB: 8192, VRAMTotalMB: 16384}
	runProbe = func() (Snapshot, bool) { return want, true }

	probe, ok := Sample()

	assert.Equal(t, want, probe, "Sample must return the probe's reading")
	assert.True(t, ok, "Sample must return the probe's ok")
}

func TestRunProbeSeamInjectable(t *testing.T) {
	orig := runProbe
	t.Cleanup(func() { runProbe = orig })

	cases := []struct {
		name   string
		probe  func() (Snapshot, bool)
		want   Snapshot
		wantOK bool
	}{
		{
			name:   "no signal keeps caller's last good",
			probe:  func() (Snapshot, bool) { return Snapshot{}, false },
			want:   Snapshot{},
			wantOK: false,
		},
		{
			name: "busy slots surface as a reading",
			probe: func() (Snapshot, bool) {
				return Snapshot{SlotsBusy: 1, SlotsTotal: 2, VRAMUsedMB: 8192, VRAMTotalMB: 16384}, true
			},
			want:   Snapshot{SlotsBusy: 1, SlotsTotal: 2, VRAMUsedMB: 8192, VRAMTotalMB: 16384},
			wantOK: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			runProbe = tc.probe

			got, ok := Sample()

			assert.Equal(t, tc.want, got)
			assert.Equal(t, tc.wantOK, ok)
		})
	}
}
