package cluster

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/YuriyVodyasov/llm-router/internal/gpuinfo"
	"github.com/YuriyVodyasov/llm-router/internal/llmstat"
	"github.com/YuriyVodyasov/llm-router/internal/occupied"
	"github.com/YuriyVodyasov/llm-router/internal/ollama"
	"github.com/YuriyVodyasov/llm-router/internal/sysinfo"
	"github.com/YuriyVodyasov/llm-router/internal/tunnelfb"
)

// resourcesInterval is the telemetry cadence.
const resourcesInterval = 2 * time.Second

// resourcesSnapshot bundles everything the periodic resource loop gathers.
type resourcesSnapshot struct {
	gpu gpuinfo.Summary
	sys sysinfo.Snapshot
}

// LoadSource exposes live tunnel concurrency for self-announcements; satisfied
// by *egress.Server (interface so tests can fake it). LastBusy reports the
// timestamp of the most recent local-Ollama 503.
type LoadSource interface {
	CurrentLoad() tunnelfb.LoadInfo
	LastBusy() time.Time
}

// busyCooldown bounds how long a local-Ollama 503 (scheduler queue full, a
// peak signal) keeps the node busy — long enough to outlast the 2 s cadence,
// short enough to recover once the queue clears.
const busyCooldown = 15 * time.Second

// readSysinfo, readGPU, readPS and readLlmStat are package vars so tests can
// inject failures; each seam mirrors the production read it shadows.
//
//nolint:gochecknoglobals // injection seams for regression tests
var (
	readSysinfo = sysinfo.Read
	readGPU     = gpuinfo.Sample
	readPS      = ollama.Processes
	readLlmStat = llmstat.Sample
)

// telemetry owns the resource snapshot (GPU + memory + load), the tunnel load
// feed, the Ollama /api/ps busy feed and the occupied detector sampling, all
// driven by one synchronized loop.
type telemetry struct {
	detector  *occupied.Detector
	bump      func()
	gen       func() uint64
	ollamaURL string

	wg sync.WaitGroup

	// res caches the latest resource snapshot for announcements and the console.
	res atomic.Value // *resourcesSnapshot

	// tunnel holds the attached egress role (LoadSource) whose live
	// inflight/queue feed self-announcements.
	tunnel atomic.Value // LoadSource
}

func newTelemetry(detector *occupied.Detector, bump func(), gen func() uint64, ollamaURL string) *telemetry {
	return &telemetry{
		detector:  detector,
		bump:      bump,
		gen:       gen,
		ollamaURL: ollamaURL,
		wg:        sync.WaitGroup{},
		res:       atomic.Value{},
		tunnel:    atomic.Value{},
	}
}

// Serve starts the resource loop, tracked in wg so shutdown can wait for it.
func (t *telemetry) Serve(ctx context.Context) {
	t.wg.Go(func() { t.loop(ctx) })
}

// loop gathers hardware telemetry (GPU, RAM/swap, load) and feeds the combined
// utilization into the occupied detector on one cadence; a busy/free flip bumps
// the generation so peers learn it.
func (t *telemetry) loop(ctx context.Context) {
	src := occupied.NewMaxSource(
		occupied.NewCPU(),
		gpuSource{telemetry: t},
		tunnelSource{telemetry: t},
		psBusySource{telemetry: t},
		busySource{telemetry: t},
		llmstatSource{telemetry: t},
	)

	ticker := time.NewTicker(resourcesInterval)
	defer ticker.Stop()

	t.sample()
	t.observe(ctx, src, true) // warm-up CPU baseline

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			t.sample()
			t.observe(ctx, src, false)
		}
	}
}

// observe reads one sample, feeds the detector and bumps the generation on a
// busy/free flip; the warm-up call discards the CPU baseline so the average
// starts clean.
func (t *telemetry) observe(ctx context.Context, src occupied.Source, warmUp bool) {
	value, ok, err := src.Next(ctx)
	if err != nil {
		slog.Warn("cluster: occupied sampling", "error", err)

		return
	}

	if warmUp && !ok {
		return
	}

	previous := t.detector.Occupied()

	if newState := t.detector.Observe(value, time.Now()); newState != previous {
		t.bump()
		slog.Info("cluster: user_occupied changed", "occupied", newState, "generation", t.gen())
	}
}

// sample preserves the last good reading on transient errors: a failed sysinfo
// or GPU read must not announce zeros (which would misroute the router onto a
// busy node). Each pass copies the prior snapshot so concurrent readers keep the
// old pointer instead of racing an in-place write.
func (t *telemetry) sample() {
	snap := newResourcesSnapshot()

	prev, ok := t.res.Load().(*resourcesSnapshot)
	if ok {
		*snap = *prev
	}

	sysSnap, err := readSysinfo()
	if err != nil {
		slog.Warn("cluster: read sysinfo", "error", err)
	} else {
		snap.sys = sysSnap
	}

	gpu, ok := readGPU()
	if !ok {
		slog.Warn("cluster: GPU read failed, keeping last good reading")
	} else {
		snap.gpu = gpu
	}

	t.res.Store(snap)
}

func (t *telemetry) snapshot() *resourcesSnapshot {
	snap, ok := t.res.Load().(*resourcesSnapshot)
	if !ok {
		return newResourcesSnapshot()
	}

	return snap
}

// newResourcesSnapshot is the zero-value snapshot returned before the first
// reading lands.
//
//nolint:exhaustruct_v5 // the fields are filled in by subsequent sample() passes
func newResourcesSnapshot() *resourcesSnapshot {
	return &resourcesSnapshot{}
}

func (t *telemetry) attachLoad(src LoadSource) {
	t.tunnel.Store(src)
}

// loadSnapshot reads the live inflight/queue pair; zeros before the egress
// role attached or while it is disabled.
func (t *telemetry) loadSnapshot() (uint32, uint32) {
	src, ok := t.tunnel.Load().(LoadSource)
	if !ok || src == nil {
		return 0, 0
	}

	load := src.CurrentLoad()

	return load.Inflight, load.Queue
}

// busyTime reads the attached egress role's last local-Ollama 503 timestamp; the
// zero time before the egress role attached or when it has never seen one.
func (t *telemetry) busyTime() time.Time {
	src, ok := t.tunnel.Load().(LoadSource)
	if !ok || src == nil {
		return time.Time{}
	}

	return src.LastBusy()
}

// gpuSource adapts the cached resource snapshot to occupied.Source.
type gpuSource struct {
	telemetry *telemetry
}

// Next reports GPU utilization; a node without GPUs stays in permanent
// warm-up, leaving the CPU as the only occupied heuristic input.
func (s gpuSource) Next(context.Context) (float64, bool, error) {
	snap, ok := s.telemetry.res.Load().(*resourcesSnapshot)
	if !ok || snap.gpu.Count == 0 {
		return 0, false, nil
	}

	return float64(snap.gpu.MaxUtilPct), true, nil
}

// tunnelSource adapts the live tunnel inflight counter to occupied.Source: an
// egress role proxying traffic to the local Ollama is occupied by its user.
type tunnelSource struct {
	telemetry *telemetry
}

// Next reports 100% while any upstream stream is in flight (Ollama's queue-full
// 503 only fires later); zero when none and before the egress role attached.
func (s tunnelSource) Next(_ context.Context) (float64, bool, error) {
	inflight, _ := s.telemetry.loadSnapshot()
	if inflight == 0 {
		return 0, false, nil
	}

	return 100, true, nil //nolint:mnd // busy scale
}

// psBusySource adapts Ollama's /api/ps resident-model list to occupied.Source:
// a model kept in VRAM (size_vram>0, not yet expired) means the user is using
// it even when the CPU/GPU heuristic reads idle. A missing/erring Ollama or
// empty resident list contributes nothing.
type psBusySource struct {
	telemetry *telemetry
}

// Next reports 100% while Ollama keeps at least one model resident in VRAM
// past its keep-alive deadline; otherwise warm-up. A read error skips the
// reading — a hung Ollama neither pins the node busy nor fails the tick.
func (s psBusySource) Next(ctx context.Context) (float64, bool, error) {
	if s.telemetry.ollamaURL == "" {
		return 0, false, nil
	}

	processes, err := readPS(ctx, s.telemetry.ollamaURL)
	if err != nil {
		slog.Warn("cluster: read ollama processes", "error", err)

		return 0, false, nil
	}

	now := time.Now().Unix()
	for _, p := range processes {
		if p.SizeVRAM > 0 && p.ExpiryAt > now {
			return 100, true, nil //nolint:mnd // busy scale
		}
	}

	return 0, false, nil
}

// busySource adapts the egress role's last local-Ollama 503 timestamp to
// occupied.Source: the strictest busy signal (scheduler queue full) but a late
// one; it marks the node busy for busyCooldown so the auto layer reacts even
// when CPU/GPU/ps read idle in the gap.
type busySource struct {
	telemetry *telemetry
}

// Next reports 100% for busyCooldown after the last local-Ollama 503; otherwise
// warm-up.
func (s busySource) Next(_ context.Context) (float64, bool, error) {
	last := s.telemetry.busyTime()
	if last.IsZero() || time.Since(last) > busyCooldown {
		return 0, false, nil
	}

	return 100, true, nil //nolint:mnd // busy scale
}

// llmstatSource adapts the local llama-server slot state to occupied.Source. A
// busy generating slot is the most precise "a user is generating now" signal
// the other heuristics lack; no server or a failed probe stays in warm-up
// (keep-last-good, as gpuinfo), so absence is never read as free.
type llmstatSource struct {
	telemetry *telemetry
}

// Next reports 100% while a local llama-server slot is busy; otherwise warm-up.
func (s llmstatSource) Next(_ context.Context) (float64, bool, error) {
	snap, ok := readLlmStat()
	if !ok {
		return 0, false, nil
	}

	if snap.SlotsBusy > 0 {
		return 100, true, nil //nolint:mnd // busy scale
	}

	return 0, false, nil
}
