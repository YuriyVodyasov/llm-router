//go:build linux

package gpuinfo

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// writeFiles materializes relPath->content entries under root.
func writeFiles(t *testing.T, root string, files map[string]string) {
	t.Helper()

	for name, content := range files {
		full := filepath.Join(root, name)

		require.NoError(t, os.MkdirAll(filepath.Dir(full), 0o755))
		require.NoError(t, os.WriteFile(full, []byte(content), 0o644))
	}
}

// fakeAMDCard builds a minimal amdgpu sysfs tree and links it as cardN.
func fakeAMDCard(t *testing.T, drmClass, busy, vramTotal, vramUsed, gttTotal, gttUsed string) {
	t.Helper()

	deviceDir := filepath.Join(t.TempDir(), "pci", "0000:41:00.0")

	files := map[string]string{
		"vendor":           "0x1002\n",
		"gpu_busy_percent": busy,
	}

	if vramTotal != "" {
		files["mem_info_vram_total"] = vramTotal
		files["mem_info_vram_used"] = vramUsed
	}

	if gttTotal != "" {
		files["mem_info_gtt_total"] = gttTotal
		files["mem_info_gtt_used"] = gttUsed
	}

	writeFiles(t, deviceDir, files)
	require.NoError(t, os.Symlink("amdgpu", filepath.Join(deviceDir, "driver")))

	card := filepath.Join(drmClass, "card7")

	require.NoError(t, os.MkdirAll(card, 0o755))
	require.NoError(t, os.Symlink(deviceDir, filepath.Join(card, "device")))
}

func TestAMDDeviceReadsSysfsAndSumsGTT(t *testing.T) {
	drmClass := t.TempDir()
	fakeAMDCard(t, drmClass, "37\n",
		"8589934592", "1073741824", // 8192 MiB total / 1024 MiB used
		"2147483648", "536870912") // 2048 MiB GTT total / 512 MiB used

	devices, err := amdDevices(drmClass)
	require.NoError(t, err)

	require.Len(t, devices, 1)

	dev := devices[0]

	assert.Equal(t, VendorAMD, dev.Vendor)
	assert.Equal(t, "amdgpu", dev.Name)
	assert.Equal(t, "0000:41:00.0", dev.PciID)
	assert.Equal(t, uint8(37), dev.UtilPct)

	// APU semantics: VRAM + GTT heaps summed, like nvtop's integrated branch.
	assert.EqualValues(t, 8192+2048, dev.VRAMTotalMB)
	assert.EqualValues(t, 1024+512, dev.VRAMUsedMB)
}

func TestAMDDGPUIgnoresMissingGTT(t *testing.T) {
	drmClass := t.TempDir()
	fakeAMDCard(t, drmClass, "75\n", "17179869184", "4294967296", "", "")

	devices, err := amdDevices(drmClass)
	require.NoError(t, err)

	require.Len(t, devices, 1)

	dev := devices[0]

	assert.Equal(t, uint8(75), dev.UtilPct)
	assert.EqualValues(t, 16384, dev.VRAMTotalMB, "discrete budget is VRAM only")
	assert.EqualValues(t, 4096, dev.VRAMUsedMB)
}

func TestAMDSkipsForeignAndBrokenCards(t *testing.T) {
	root := t.TempDir()
	drmClass := filepath.Join(root, "drm")

	fakeAMDCard(t, drmClass, "33\n", "8589934592", "1048576", "", "")

	// NVIDIA vendor: handled by the NVML backend, skipped here.
	nvDevice := filepath.Join(root, "pci", "0000:42:00.0")
	writeFiles(t, nvDevice, map[string]string{"vendor": "0x10de\n", "gpu_busy_percent": "66\n"})

	nvCard := filepath.Join(drmClass, "card1")

	require.NoError(t, os.MkdirAll(nvCard, 0o755))
	require.NoError(t, os.Symlink(nvDevice, filepath.Join(nvCard, "device")))

	// Non-PCI card (simpledrm): no vendor file.
	require.NoError(t, os.MkdirAll(filepath.Join(drmClass, "card2"), 0o755))

	// AMD vendor without counters (early probe window): skipped.
	broken := filepath.Join(root, "pci", "0000:44:00.0")
	writeFiles(t, broken, map[string]string{"vendor": "0x1002\n"})

	brokenCard := filepath.Join(drmClass, "card3")

	require.NoError(t, os.MkdirAll(brokenCard, 0o755))
	require.NoError(t, os.Symlink(broken, filepath.Join(brokenCard, "device")))

	devices, err := amdDevices(drmClass)
	require.NoError(t, err)

	assert.Len(t, devices, 1, "only the working amdgpu card is enumerated")
}

func TestAMDCacheReReadsCountersEachSample(t *testing.T) {
	drmClass := t.TempDir()

	deviceDir := filepath.Join(t.TempDir(), "pci", "0000:43:00.0")
	writeFiles(t, deviceDir, map[string]string{
		"vendor":              "0x1002\n",
		"gpu_busy_percent":    "10\n",
		"mem_info_vram_total": "8589934592", "mem_info_vram_used": "1073741824",
		"mem_info_gtt_total": "2147483648", "mem_info_gtt_used": "536870912",
	})
	require.NoError(t, os.Symlink("amdgpu", filepath.Join(deviceDir, "driver")))

	card := filepath.Join(drmClass, "card9")
	require.NoError(t, os.MkdirAll(card, 0o755))
	require.NoError(t, os.Symlink(deviceDir, filepath.Join(card, "device")))

	first, err := amdDevices(drmClass)
	require.NoError(t, err)
	require.Len(t, first, 1)
	assert.EqualValues(t, 10, first[0].UtilPct)

	// The card discovery is cached, but the utilization counters must be
	// re-read on every sample — otherwise sampling would go stale.
	require.NoError(t, os.WriteFile(filepath.Join(deviceDir, "gpu_busy_percent"), []byte("55\n"), 0o644))

	second, err := amdDevices(drmClass)
	require.NoError(t, err)
	require.Len(t, second, 1)
	assert.EqualValues(t, 55, second[0].UtilPct, "mutable counters re-read despite cached discovery")
}

func TestMBFromBytesRejectsGarbage(t *testing.T) {
	assert.Zero(t, mbFromBytes("not-a-number"))
	assert.EqualValues(t, 100, mbFromBytes("104857600\n"))
}
