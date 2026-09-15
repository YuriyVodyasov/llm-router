package cluster

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/YuriyVodyasov/llm-router/internal/gpuinfo"
	"github.com/YuriyVodyasov/llm-router/internal/llmstat"
	"github.com/YuriyVodyasov/llm-router/internal/occupied"
	"github.com/YuriyVodyasov/llm-router/internal/ollama"
	"github.com/YuriyVodyasov/llm-router/internal/sysinfo"
	"github.com/YuriyVodyasov/llm-router/internal/tunnelfb"
)

// dirSource is a deterministic occupied.Source so observe can be driven
// without touching the real /proc-backed CPU sampler.
type dirSource struct {
	value float64
}

func (s *dirSource) Next(context.Context) (float64, bool, error) {
	return s.value, true, nil
}

// testTelemetry wires a telemetry component over an isolated generation
// counter and a real detector with the given threshold/sustain.
func testTelemetry(threshold float64, sustain time.Duration) (*telemetry, *atomic.Uint64, *occupied.Detector) {
	var gen atomic.Uint64

	detector := occupied.New(occupied.Config{Threshold: threshold, Sustain: sustain})

	return newTelemetry(detector, func() { gen.Add(1) }, gen.Load, ""), &gen, detector
}

// TestPollOccupiedFeedsDetectorAndBumpsGeneration: the unified resource loop
// must push a sustained above-threshold sample through the detector and bump
// the generation exactly once on the busy flip (so peers learn via sync).
func TestPollOccupiedFeedsDetectorAndBumpsGeneration(t *testing.T) {
	tm, gen, detector := testTelemetry(50, 5*time.Millisecond)
	gen.Store(1)

	src := &dirSource{value: 95}

	tm.observe(t.Context(), src, false) // above threshold: arms the sustain clock
	require.False(t, detector.Occupied(), "sustain not yet elapsed")
	assert.EqualValues(t, 1, gen.Load(), "no flip yet")

	time.Sleep(10 * time.Millisecond)

	tm.observe(t.Context(), src, false) // sustained past Sustain: engages
	require.True(t, detector.Occupied())
	assert.EqualValues(t, 2, gen.Load(), "busy flip must bump the generation")

	// Same state again must not bump again.
	tm.observe(t.Context(), src, false)
	assert.EqualValues(t, 2, gen.Load(), "no bump while staying occupied")
}

// TestPollOccupiedIgnoresIdleNode: below-threshold utilization never engages
// the detector nor bumps the generation.
func TestPollOccupiedIgnoresIdleNode(t *testing.T) {
	tm, gen, detector := testTelemetry(50, time.Second)
	gen.Store(1)

	src := &dirSource{value: 5}

	tm.observe(t.Context(), src, false)
	tm.observe(t.Context(), src, false)

	require.False(t, detector.Occupied())
	assert.EqualValues(t, 1, gen.Load(), "idle must never bump the generation")
}

func TestCurrentStateCarriesResourceSnapshot(t *testing.T) {
	n := testNode(t)

	n.telemetry.res.Store(&resourcesSnapshot{
		gpu: gpuinfo.Summary{
			Count:       2,
			Name:        "NVIDIA GeForce GTX 1070",
			MaxUtilPct:  87,
			VRAMTotalMB: 24576,
			VRAMUsedMB:  4196,
		},
		sys: sysinfo.Snapshot{
			CPUCores:    8,
			RAMTotalMB:  32768,
			RAMUsedMB:   24576,
			SwapTotalMB: 8192,
			SwapUsedMB:  512,
			Load1:       2.5,
		},
	})

	state := n.CurrentState()

	assert.Equal(t, "NVIDIA GeForce GTX 1070", state.GPU)
	assert.EqualValues(t, 2, state.GPUCount)
	assert.Equal(t, uint8(87), state.GPUUtilPercent)
	assert.EqualValues(t, 24576, state.VRAMTotalMB)
	assert.EqualValues(t, 4196, state.VRAMUsedMB)

	assert.EqualValues(t, 8, state.CPUCores)
	assert.EqualValues(t, 32768, state.RAMMB)
	assert.EqualValues(t, 24576, state.RAMUsedMB)
	assert.EqualValues(t, 8192, state.SwapTotalMB)
	assert.EqualValues(t, 512, state.SwapUsedMB)
	assert.InDelta(t, 2.5, state.Load1, 0.001)
	assert.Equal(t, uint8(31), state.LoadPercent, "load1/cores normalized to percent")

	// Telemetry rides the periodic sync like load — no generation bump.
	assert.EqualValues(t, 1, n.gen.Load())
}

func TestGPUSourceReportsUtilization(t *testing.T) {
	tm, _, _ := testTelemetry(0, 0)
	src := gpuSource{telemetry: tm}

	// No sample yet: permanent warm-up, detector relies on CPU only.
	value, ok, err := src.Next(t.Context())
	require.NoError(t, err)
	assert.False(t, ok)
	assert.Zero(t, value)

	tm.res.Store(&resourcesSnapshot{gpu: gpuinfo.Summary{Count: 1, MaxUtilPct: 64}})

	value, ok, err = src.Next(t.Context())
	require.NoError(t, err)
	assert.True(t, ok)
	assert.InDelta(t, 64, value, 0.001)
}

func TestGPUSourceNodeWithoutGPUsStaysCold(t *testing.T) {
	tm, _, _ := testTelemetry(0, 0)
	tm.res.Store(&resourcesSnapshot{gpu: gpuinfo.Summarize(nil)})

	_, ok, err := gpuSource{telemetry: tm}.Next(t.Context())

	require.NoError(t, err)
	assert.False(t, ok, "empty snapshot must not feed the occupied heuristic")
}

func TestRefreshResourcesKeepsLastGoodSnapshotOnError(t *testing.T) {
	tm, _, _ := testTelemetry(0, 0)

	orig := readSysinfo
	t.Cleanup(func() { readSysinfo = orig })

	readSysinfo = func() (sysinfo.Snapshot, error) {
		return sysinfo.Snapshot{CPUCores: 4, RAMTotalMB: 16000, Load1: 1}, nil
	}

	tm.sample()
	require.EqualValues(t, 16000, tm.snapshot().sys.RAMTotalMB)

	// Transient failure: the previous reading must survive, not zero out.
	readSysinfo = func() (sysinfo.Snapshot, error) {
		return sysinfo.Snapshot{}, errors.New("procfs unavailable")
	}

	tm.sample()

	sys := tm.snapshot().sys
	assert.EqualValues(t, 16000, sys.RAMTotalMB, "failure must keep last good reading")
	assert.EqualValues(t, 4, sys.CPUCores)
	assert.InDelta(t, 1, sys.Load1, 0.001)
}

// TestRefreshResourcesKeepsLastGoodGPUOnError: a transient GPU discovery
// failure must keep the previous summary instead of announcing an empty
// snapshot, which would wipe NodeState's GPU fields and misroute the cluster
// onto a node that is in fact busy.
func TestRefreshResourcesKeepsLastGoodGPUOnError(t *testing.T) {
	tm, _, _ := testTelemetry(0, 0)

	origSys, origGPU := readSysinfo, readGPU
	t.Cleanup(func() {
		readSysinfo = origSys
		readGPU = origGPU
	})

	readSysinfo = func() (sysinfo.Snapshot, error) {
		return sysinfo.Snapshot{}, nil
	}

	readGPU = func() (gpuinfo.Summary, bool) {
		return gpuinfo.Summary{Count: 1, MaxUtilPct: 87, VRAMTotalMB: 24576, VRAMUsedMB: 4096}, true
	}

	tm.sample()
	require.Equal(t, 1, tm.snapshot().gpu.Count)
	require.EqualValues(t, 4096, tm.snapshot().gpu.VRAMUsedMB)

	// Transient discovery failure: the last good GPU reading must survive.
	readGPU = func() (gpuinfo.Summary, bool) {
		return gpuinfo.Summary{}, false
	}

	tm.sample()

	gpu := tm.snapshot().gpu
	assert.Equal(t, 1, gpu.Count, "failure must keep last good GPU reading")
	assert.EqualValues(t, 87, gpu.MaxUtilPct)
	assert.EqualValues(t, 24576, gpu.VRAMTotalMB)
	assert.EqualValues(t, 4096, gpu.VRAMUsedMB)
}

// TestTunnelSourceMarksBusyWhenInflight: any in-flight upstream proxy stream
// is a busy signal to the occupied heuristic; no egress role, or an idle
// tunnel, keeps the detector in warm-up.
func TestTunnelSourceMarksBusyWhenInflight(t *testing.T) {
	tm, _, _ := testTelemetry(0, 0)

	// No egress attached: warm-up, the source contributes nothing.
	_, ok, err := tunnelSource{telemetry: tm}.Next(t.Context())
	require.NoError(t, err)
	assert.False(t, ok, "no tunnel must not feed the occupied heuristic")

	tm.attachLoad(fakeTunnelLoad{load: tunnelfb.LoadInfo{Inflight: 3}})

	value, ok, err := tunnelSource{telemetry: tm}.Next(t.Context())
	require.NoError(t, err)
	assert.True(t, ok)
	assert.InDelta(t, 100, value, 0.001, "in-flight stream must mark the node busy")
}

// TestPSBusySourceMarksBusyWhenModelResident: a model Ollama keeps resident in
// VRAM (size_vram>0 and not yet expired) is a busy signal to the occupied
// heuristic even when CPU/GPU read idle. An empty resident list, an expired or
// zero-VRAM entry, a missing Ollama URL, and a read error all keep the
// detector in warm-up so the CPU+GPU+tunnel heuristics still decide.
func TestPSBusySourceMarksBusyWhenModelResident(t *testing.T) {
	orig := readPS
	t.Cleanup(func() { readPS = orig })

	tests := []struct {
		name    string
		ollama  bool
		procs   []ollama.Process
		err     error
		wantOK  bool
		wantVal float64
	}{
		{
			name:    "resident unexpired model is busy",
			ollama:  true,
			procs:   []ollama.Process{{Name: "llama3.2", SizeVRAM: 4096, ExpiryAt: time.Now().Add(time.Minute).Unix()}},
			wantOK:  true,
			wantVal: 100,
		},
		{
			name:   "empty resident list is warm-up",
			ollama: true,
			procs:  []ollama.Process{},
			wantOK: false,
		},
		{
			name:   "expired model is warm-up",
			ollama: true,
			procs:  []ollama.Process{{Name: "llama3.2", SizeVRAM: 4096, ExpiryAt: time.Now().Add(-time.Minute).Unix()}},
			wantOK: false,
		},
		{
			name:   "zero-vram model is warm-up",
			ollama: true,
			procs:  []ollama.Process{{Name: "llama3.2", SizeVRAM: 0, ExpiryAt: time.Now().Add(time.Minute).Unix()}},
			wantOK: false,
		},
		{
			name:   "no ollama url is warm-up",
			ollama: false,
			procs:  []ollama.Process{{Name: "llama3.2", SizeVRAM: 4096, ExpiryAt: time.Now().Add(time.Minute).Unix()}},
		},
		{
			name:   "read error is skipped without failing the tick",
			ollama: true,
			err:    errors.New("ollama down"),
			procs:  []ollama.Process{},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tm, _, _ := testTelemetry(0, 0)

			if tt.ollama {
				tm.ollamaURL = "http://127.0.0.1:11434"
			}

			readPS = func(_ context.Context, _ string) ([]ollama.Process, error) {
				return tt.procs, tt.err
			}

			val, ok, err := psBusySource{telemetry: tm}.Next(t.Context())
			require.NoError(t, err, "a ps source failure must not fail the tick")
			assert.Equal(t, tt.wantOK, ok)
			assert.InDelta(t, tt.wantVal, val, 0.001)
		})
	}
}

// TestBusySourceMarksBusyWithinCooldown: a local-Ollama 503 keeps the node busy
// for busyCooldown; no egress role, a stale stamp, or a fresh zero stamp all
// stay in warm-up so the CPU/GPU/tunnel/ps heuristics decide.
func TestBusySourceMarksBusyWithinCooldown(t *testing.T) {
	tests := []struct {
		name   string
		attach bool
		busy   time.Time
		wantOK bool
	}{
		{
			name:   "no egress role is warm-up",
			attach: false,
		},
		{
			name:   "zero busy stamp is warm-up",
			attach: true,
		},
		{
			name:   "fresh 503 is busy",
			attach: true,
			busy:   time.Now(),
			wantOK: true,
		},
		{
			name:   "stale 503 past cooldown is warm-up",
			attach: true,
			busy:   time.Now().Add(-busyCooldown - time.Second),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tm, _, _ := testTelemetry(0, 0)

			if tt.attach {
				tm.attachLoad(fakeTunnelLoad{busy: tt.busy})
			}

			_, ok, err := busySource{telemetry: tm}.Next(t.Context())
			require.NoError(t, err)
			assert.Equal(t, tt.wantOK, ok)
		})
	}
}

// TestLlmstatSourceMarksBusyWhenSlotBusy: a busy local llama-server slot marks
// the node busy; a free slot, no slot counter, or a failed probe (ok == false,
// the keep-last-good / warm-up case) leave the node to the other heuristics. The
// source cannot tell "no server" from "probe failed" apart, but both must read
// as warm-up so the detector keeps its last good reading.
func TestLlmstatSourceMarksBusyWhenSlotBusy(t *testing.T) {
	orig := readLlmStat

	t.Cleanup(func() { readLlmStat = orig })

	tests := []struct {
		name   string
		snap   llmstat.Snapshot
		ok     bool
		wantOK bool
	}{
		{
			name:   "busy slot is busy",
			snap:   llmstat.Snapshot{SlotsBusy: 1, SlotsTotal: 2},
			ok:     true,
			wantOK: true,
		},
		{
			name: "free slot is warm-up",
			snap: llmstat.Snapshot{SlotsBusy: 0, SlotsTotal: 2},
			ok:   true,
		},
		{
			name: "no local server is warm-up",
			snap: llmstat.Snapshot{},
			ok:   false,
		},
		{
			name: "probe failure is warm-up (keep last good)",
			snap: llmstat.Snapshot{},
			ok:   false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tm, _, _ := testTelemetry(0, 0)

			readLlmStat = func() (llmstat.Snapshot, bool) {
				return tt.snap, tt.ok
			}

			_, ok, err := llmstatSource{telemetry: tm}.Next(t.Context())
			require.NoError(t, err, "a llmstat failure must not fail the tick")
			assert.Equal(t, tt.wantOK, ok)
		})
	}
}
