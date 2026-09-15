package sysinfo

import (
	"errors"
	"testing"

	"github.com/shirou/gopsutil/v4/mem"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Read is a thin adapter over gopsutil; the meaningful assertions are that
// real counters come back sane on a live machine.
func TestReadReturnsSaneLiveCounters(t *testing.T) {
	snap, err := Read()
	require.NoError(t, err)

	assert.Positive(t, snap.CPUCores)
	assert.Positive(t, snap.RAMTotalMB, "every machine reports total RAM")
	assert.LessOrEqual(t, snap.RAMUsedMB, snap.RAMTotalMB)
	assert.LessOrEqual(t, snap.SwapUsedMB, snap.SwapTotalMB)
	assert.GreaterOrEqual(t, snap.Load1, float32(0))
}

// A swap read failure must degrade the swap fields to zero, not drop the whole
// snapshot: RAM and load staying accurate is what keeps the node from being
// announced as idle (and overloaded by the router) in swap-less sandboxes.
func TestReadKeepsRAMAndLoadWhenSwapFails(t *testing.T) {
	orig := readSwap
	readSwap = func() (*mem.SwapMemoryStat, error) { return nil, errors.New("swap denied") }
	t.Cleanup(func() { readSwap = orig })

	snap, err := Read()
	require.NoError(t, err, "swap failure must not fail the snapshot")

	assert.Equal(t, uint64(0), snap.SwapTotalMB, "swap fields degrade to zero on failure")
	assert.Equal(t, uint64(0), snap.SwapUsedMB)
	assert.Positive(t, snap.RAMTotalMB, "RAM survives the swap failure")
	assert.GreaterOrEqual(t, snap.Load1, float32(0), "load survives the swap failure")
}

func TestLoadPercentNormalizesLoadByCoreCount(t *testing.T) {
	cases := []struct {
		name        string
		cores       uint32
		load1       float32
		wantPercent uint8
	}{
		{name: "idle box", cores: 8, load1: 0.5, wantPercent: 6},
		{name: "fully saturated", cores: 4, load1: 4, wantPercent: 100},
		{name: "oversubscribed clamps at 100", cores: 2, load1: 9, wantPercent: 100},
		{name: "zero cores guards division", cores: 0, load1: 3, wantPercent: 0},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			snap := Snapshot{CPUCores: tc.cores, Load1: tc.load1}

			assert.Equal(t, tc.wantPercent, snap.LoadPercent())
		})
	}
}
