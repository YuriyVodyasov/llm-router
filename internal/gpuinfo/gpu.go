// Package gpuinfo samples GPU/accelerator utilization and memory for the
// local node. Backends mirror the debugged nvtop probes: AMD amdgpu counters
// come straight from sysfs (pure Go), NVIDIA comes from NVML behind the
// `nvml` build tag (cgo + dlopen, so default builds stay cgo-free), and
// Apple Silicon reads Metal/IORegistry on darwin. Nodes without GPUs simply
// report an empty snapshot.
package gpuinfo

import "github.com/YuriyVodyasov/llm-router/internal/units"

// Vendor names reported by the backends.
const (
	VendorNVIDIA = "nvidia"
	VendorAMD    = "amd"
	VendorApple  = "apple"
)

// Device is one accelerator as seen by its vendor backend.
type Device struct {
	Vendor string // "nvidia" or "amd"
	Name   string // marketing name when the driver provides one
	PciID  string // domain:bus:device.function

	UtilPct     uint8  // engine utilization, 0..100
	VRAMTotalMB uint64 // memory budget (APUs: VRAM + GTT), MiB
	VRAMUsedMB  uint64 // MiB
}

// Summary aggregates a snapshot into the per-node numbers carried in
// NodeState and shown in the console.
type Summary struct {
	Count       int
	Name        string // primary (largest VRAM) device, "" when none
	MaxUtilPct  uint8
	VRAMTotalMB uint64
	VRAMUsedMB  uint64
}

// Summarize folds devices into cluster-facing totals; ties on the largest
// VRAM keep the first device as the representative name.
func Summarize(devices []Device) Summary {
	summary := Summary{
		Count:       len(devices),
		Name:        "",
		MaxUtilPct:  0,
		VRAMTotalMB: 0,
		VRAMUsedMB:  0,
	}

	var (
		primaryName   string
		primaryVRAMMB uint64
		hasPrimary    bool
	)

	for _, dev := range devices {
		summary.VRAMTotalMB += dev.VRAMTotalMB
		summary.VRAMUsedMB += dev.VRAMUsedMB

		if dev.UtilPct > summary.MaxUtilPct {
			summary.MaxUtilPct = dev.UtilPct
		}

		if !hasPrimary || dev.VRAMTotalMB > primaryVRAMMB {
			hasPrimary = true
			primaryVRAMMB = dev.VRAMTotalMB
			primaryName = dev.Name
		}
	}

	summary.Name = primaryName

	return summary
}

// clampUint8 caps a raw utilization reading to the 0..100 percentage range
// reported to the cluster. Shared by every backend (AMD/NVML on Linux, Apple
// Metal on darwin); it lives here because it is platform-agnostic.
func clampUint8(val uint64) uint8 {
	capped := min(val, units.MaxPercent)

	return uint8(capped)
}
