//go:build linux

package gpuinfo

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
)

// vendorAMDID is the PCI vendor id amdgpu devices match on.
const vendorAMDID = "0x1002"

func mbFromBytes(raw string) uint64 {
	bytes, err := strconv.ParseUint(strings.TrimSpace(raw), 10, 64)
	if err != nil {
		return 0
	}

	const bytesPerMB = 1024 * 1024

	return bytes / bytesPerMB
}

func readTrimmed(path string) (string, error) {
	raw, readErr := os.ReadFile(path)
	if readErr != nil {
		return "", fmt.Errorf("read %s: %w", path, readErr)
	}

	return strings.TrimSpace(string(raw)), nil
}

// amdCardDesc is the hardware-invariant part of an amdgpu device, cached per
// drmClass so only counter files are re-read on each sample.
type amdCardDesc struct {
	deviceDir string
	driver    string
	pciID     string
}

// amdCardCache caches stable card discovery per drmClass.
//
//nolint:gochecknoglobals // per-class cache to avoid Glob+readlink on every 2s tick
var amdCardCache = struct {
	mu    sync.Mutex
	cards map[string][]amdCardDesc
}{mu: sync.Mutex{}, cards: make(map[string][]amdCardDesc)}

// amdDevices walks drmClass for amdgpu cards; a returned error means discovery
// itself failed, not a per-card counter error — an unreadable counter (early
// probe window) just skips that card so one broken card never poisons the node.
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

// amdCardDescs returns cached card descriptors for drmClass, discovered on first use.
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
