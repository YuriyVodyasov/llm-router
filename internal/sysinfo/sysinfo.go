// Package sysinfo reads node-wide memory and load telemetry: RAM
// (total/used), swap and the 1-minute load average. Pure Go via gopsutil;
// every call is an independent snapshot, safe for concurrent use.
package sysinfo

import (
	"fmt"
	"runtime"

	"github.com/shirou/gopsutil/v4/load"
	"github.com/shirou/gopsutil/v4/mem"
)

const (
	bytesPerMB = 1024 * 1024
	maxPercent = 100
)

// Snapshot is one reading of node memory pressure and load.
type Snapshot struct {
	CPUCores    uint32 // logical cores (load normalization base)
	RAMTotalMB  uint64
	RAMUsedMB   uint64 // used physical RAM as reported by the OS
	SwapTotalMB uint64
	SwapUsedMB  uint64
	Load1       float32
}

// readSwap is an injection seam for the swap-failure regression test.
//
//nolint:gochecknoglobals // injection seam for tests (pattern as in cluster/telemetry.go)
var readSwap = mem.SwapMemory

// Read samples node-wide counters through gopsutil.
//
// Swap is best-effort: a swap-failure leaves the fields at zero but keeps
// RAM+load, so a container that cannot read swap does not report zero RAM/load
// and get misrouted as idle. RAM and load failures hard-fail so telemetry keeps
// its last good reading instead of a per-field zero.
func Read() (Snapshot, error) {
	var snap Snapshot

	snap.CPUCores = uint32(runtime.NumCPU()) //nolint:gosec // core counts are far below uint32

	vmem, err := mem.VirtualMemory()
	if err != nil {
		return Snapshot{}, fmt.Errorf("read virtual memory: %w", err)
	}

	snap.RAMTotalMB = vmem.Total / bytesPerMB
	snap.RAMUsedMB = vmem.Used / bytesPerMB

	swap, err := readSwap()
	if err != nil {
		snap.SwapTotalMB = 0
		snap.SwapUsedMB = 0
	} else {
		snap.SwapTotalMB = swap.Total / bytesPerMB
		snap.SwapUsedMB = swap.Used / bytesPerMB
	}

	avg, err := load.Avg()
	if err != nil {
		return Snapshot{}, fmt.Errorf("read load average: %w", err)
	}

	snap.Load1 = float32(avg.Load1)

	return snap, nil
}

// LoadPercent normalizes load1 to a 0..100 CPU-saturation estimate relative to
// the logical core count; it is the machine-wide number the router scores on.
func (s Snapshot) LoadPercent() uint8 {
	if s.CPUCores == 0 {
		return 0
	}

	pct := s.Load1 / float32(s.CPUCores) * maxPercent
	if pct > maxPercent {
		return maxPercent
	}

	return uint8(max(pct, 0))
}
