package gpuinfo

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestSummarizeEmpty(t *testing.T) {
	summary := Summarize(nil)

	assert.Zero(t, summary.Count)
	assert.Empty(t, summary.Name)
	assert.Zero(t, summary.MaxUtilPct)
	assert.Zero(t, summary.VRAMTotalMB)
}

func TestSummarizeAggregatesAndPicksPrimaryByVRAM(t *testing.T) {
	devices := []Device{
		{Vendor: VendorAMD, Name: "AMD Radeon 8060S", UtilPct: 40,
			VRAMTotalMB: 16384, VRAMUsedMB: 4096},
		{Vendor: VendorNVIDIA, Name: "NVIDIA GeForce GTX 1070", UtilPct: 95,
			VRAMTotalMB: 8192, VRAMUsedMB: 100},
	}

	summary := Summarize(devices)

	assert.Equal(t, 2, summary.Count)
	assert.Equal(t, "AMD Radeon 8060S", summary.Name, "largest VRAM is primary")
	assert.Equal(t, uint8(95), summary.MaxUtilPct)
	assert.EqualValues(t, 24576, summary.VRAMTotalMB)
	assert.EqualValues(t, 4196, summary.VRAMUsedMB)
}

func TestSummarizeTieKeepsFirstDevice(t *testing.T) {
	devices := []Device{
		{Vendor: VendorAMD, Name: "first", VRAMTotalMB: 8192},
		{Vendor: VendorAMD, Name: "second", VRAMTotalMB: 8192},
	}

	assert.Equal(t, "first", Summarize(devices).Name)
}

func TestClampUint8CapsAtMaxPercent(t *testing.T) {
	assert.Equal(t, uint8(0), clampUint8(0))
	assert.Equal(t, uint8(37), clampUint8(37))
	assert.Equal(t, uint8(100), clampUint8(100))
	assert.Equal(t, uint8(100), clampUint8(150), "readings above 100 are capped")
	assert.Equal(t, uint8(100), clampUint8(1<<20), "huge readings are capped")
}
