// Package llmstat reads the local node's llama-server slot state — the most
// precise "a user is generating right now" signal the other occupied sources
// lack. It is local-only (ADR-002): /proc is readable only on the node's own
// host, so this observes the node's own generation, not foreign traffic.
//
// Backends mirror gpuinfo via a build-tag split so default builds stay
// platform-neutral.
package llmstat

// Snapshot is one reading of the local llama-server slot state; VRAM fields
// mirror gpuinfo.Summary for the same per-node numbers.
type Snapshot struct {
	SlotsBusy   int
	SlotsTotal  int
	VRAMUsedMB  uint64
	VRAMTotalMB uint64
}

// runProbe is the platform default wired to `probe`; tests override it.
//
//nolint:gochecknoglobals // injection seam for regression tests
var runProbe = probe

// Sample returns the local slot reading; ok is false when no reading was taken,
// so telemetry keeps its last good snapshot.
func Sample() (Snapshot, bool) {
	return runProbe()
}
