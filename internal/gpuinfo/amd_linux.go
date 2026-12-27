//go:build linux

package gpuinfo

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"

	"github.com/YuriyVodyasov/llm-router/internal/units"
)

// PCI vendor ids, the same constants nvtop's backends match on.
const vendorAMDID = "0x1002"

// mbFromBytes converts a sysfs byte counter into whole MiB.
func mbFromBytes(raw string) uint64 {
	bytes, err := strconv.ParseUint(strings.TrimSpace(raw), 10, 64)
	if err != nil {
		return 0
	}

	return bytes / units.BytesPerMB
}

func readTrimmed(path string) (string, error) {
	raw, readErr := os.ReadFile(path)
	if readErr != nil {
		return "", fmt.Errorf("read %s: %w", path, readErr)
	}

	return strings.TrimSpace(string(raw)), nil
}

// amdCardDesc is the hardware-invariant part of an amdgpu device: the PCI device directory plus its static attributes.
// Re-discovered once per drmClass and cached; only the utilization/memory counter files are re-read on each sample.
type amdCardDesc struct {
	deviceDir string
	driver    string
	pciID     string
}

// amdCardCache caches stable card discovery per drmClass so the Glob+vendor+readlink walk runs once instead of on
// every 2s sample tick.
//
//nolint:gochecknoglobals // per-class cache to avoid Glob+readlink on every 2s tick
var amdCardCache = struct {
	mu    sync.Mutex
	cards map[string][]amdCardDesc
}{mu: sync.Mutex{}, cards: make(map[string][]amdCardDesc)}

// amdDevices walks drmClass for cards backed by the amdgpu driver. A returned error means the discovery pass itself
// failed (the Glob or directory walk could not be read); it is NOT per-card counter errors — a card whose
// gpu_busy_percent is unreadable yet (early probe window) is simply skipped, so one perpetually-broken card never
// poisons the node's whole GPU reading.
func amdDevices(drmClass string) ([]Device, error) {
	descs, err := amdCardDescs(drmClass)
	if err != nil {
		return nil, fmt.Errorf("discover amdgpu cards: %w", err)
	}

	out := make([]Device, 0, len(descs))

	for _, desc := range descs {
		busyRaw, err := readTrimmed(filepath.Join(desc.deviceDir, "gpu_busy_percent"))
		if err != nil {
			continue // counters not up yet (early probe window)
		}

		out = append(out, Device{
			Vendor:  VendorAMD,
			Name:    desc.driver,
			PciID:   desc.pciID,
			UtilPct: clampUint8(parseUintOrZero(busyRaw)),
			VRAMTotalMB: mbFromBytesAt(desc.deviceDir, "mem_info_vram_total") +
				mbFromBytesAt(desc.deviceDir, "mem_info_gtt_total"),
			VRAMUsedMB: mbFromBytesAt(desc.deviceDir, "mem_info_vram_used") +
				mbFromBytesAt(desc.deviceDir, "mem_info_gtt_used"),
		})
	}

	return out, nil
}

// amdCardDescs returns the cached stable card descriptors for drmClass, discovering and caching them on first use. It
// surfaces a discovery error only when the Glob or directory walk cannot be read; a non-PCI-backed card is skipped,
// not an error.
func amdCardDescs(drmClass string) ([]amdCardDesc, error) {
	amdCardCache.mu.Lock()
	defer amdCardCache.mu.Unlock()

	if descs, ok := amdCardCache.cards[drmClass]; ok {
		return descs, nil
	}

	cards, err := filepath.Glob(filepath.Join(drmClass, "card[0-9]*"))
	if err != nil {
		return nil, fmt.Errorf("glob %s: %w", drmClass, err)
	}

	descs := make([]amdCardDesc, 0, len(cards))

	for _, card := range cards {
		deviceDir := filepath.Join(card, "device")

		vendor, err := readTrimmed(filepath.Join(deviceDir, "vendor"))
		if err != nil || !strings.EqualFold(vendor, vendorAMDID) {
			continue // not a PCI-backed amdgpu card
		}

		descs = append(descs, amdCardDesc{
			deviceDir: deviceDir,
			driver:    driverName(deviceDir),
			pciID:     pciIDOf(card),
		})
	}

	amdCardCache.cards[drmClass] = descs

	return descs, nil
}

// --- helpers -----------------------------------------------------------------

func parseUintOrZero(raw string) uint64 {
	val, _ := strconv.ParseUint(strings.TrimSpace(raw), 10, 64)

	return val
}

func mbFromBytesAt(dir, name string) uint64 {
	raw, err := readTrimmed(filepath.Join(dir, name))
	if err != nil {
		return 0
	}

	return mbFromBytes(raw)
}

func pciIDOf(card string) string {
	link, err := os.Readlink(filepath.Join(card, "device"))
	if err != nil {
		return ""
	}

	return filepath.Base(strings.TrimSuffix(link, "/"))
}

func driverName(deviceDir string) string {
	link, err := os.Readlink(filepath.Join(deviceDir, "driver"))
	if err != nil {
		return ""
	}

	return filepath.Base(link)
}
