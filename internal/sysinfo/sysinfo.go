// Package sysinfo reads node-wide memory and load telemetry: physical RAM (total/used), swap and the 1-minute load
// average. Pure Go via gopsutil; every call is an independent snapshot, safe for concurrent use.
package sysinfo

import (
	"fmt"
	"runtime"

	"github.com/shirou/gopsutil/v4/load"
	"github.com/shirou/gopsutil/v4/mem"

	"github.com/YuriyVodyasov/llm-router/internal/units"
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

// readSwap is an injection seam for the swap-failure regression test; the rest of Read stays on the gopsutil globals.
//
//nolint:gochecknoglobals // injection seam for tests (pattern as in cluster/telemetry.go)
var readSwap = mem.SwapMemory

// Read samples /proc-backed counters through gopsutil. Swap is best-effort on purpose: some sandboxes/containers
// forbid reading the swap counters while RAM and load are fine, and an all-or-nothing Snapshot made telemetry announce
// RAM/load as zero (and the node as idle) there — a misroute risk. A swap failure leaves the fields at zero (reported
// as "no swap") and keeps RAM+load; routing never consults swap, so the degrade is safe. RAM and load failures still
// hard-fail the call: telemetry keeps its last good reading for those instead of a per-field zero.
func Read() (Snapshot, error) {
	var snap Snapshot

	snap.CPUCores = uint32(runtime.NumCPU()) //nolint:gosec // core counts are far below uint32

	vmem, err := mem.VirtualMemory()
	if err != nil {
		return Snapshot{}, fmt.Errorf("read virtual memory: %w", err)
	}

	snap.RAMTotalMB = vmem.Total / units.BytesPerMB
	snap.RAMUsedMB = vmem.Used / units.BytesPerMB

	swap, err := readSwap()
	if err != nil {
		snap.SwapTotalMB = 0
		snap.SwapUsedMB = 0
	} else {
		snap.SwapTotalMB = swap.Total / units.BytesPerMB
		snap.SwapUsedMB = swap.Used / units.BytesPerMB
	}

	avg, err := load.Avg()
	if err != nil {
		return Snapshot{}, fmt.Errorf("read load average: %w", err)
	}

	snap.Load1 = float32(avg.Load1)

	return snap, nil
}

// LoadPercent converts load1 into a 0..100 CPU-saturation estimate relative to the logical core count; this is the
// machine-wide number announced to the cluster and used by the router's least-loaded scoring.
func (s Snapshot) LoadPercent() uint8 {
	if s.CPUCores == 0 {
		return 0
	}

	pct := s.Load1 / float32(s.CPUCores) * units.MaxPercent
	if pct > units.MaxPercent {
		return units.MaxPercent
	}

	return uint8(max(pct, 0))
}
