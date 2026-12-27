// Package llmstat reads the local node's llama-server slot state — the most
// precise "a user is generating right now" signal the other occupied sources
// lack (ADR-002). /proc is readable only on the node's own host. Backends
// mirror gpuinfo (build-tag split); Sample delegates to the runProbe seam.
package llmstat

// Snapshot is one reading of the local llama-server's slot state. SlotsBusy is
// the count of slots currently generating; SlotsTotal is the configured count
// (num_parallel). VRAMUsedMB / VRAMTotalMB mirror gpuinfo.Summary so the
// detector and console can fold slot state into the same per-node numbers.
type Snapshot struct {
	SlotsBusy   int
	SlotsTotal  int
	VRAMUsedMB  uint64
	VRAMTotalMB uint64
}

// runProbe is the platform default; sample_<os>.go declares `probe` and this
// var initializer wires it in. Tests override runProbe.
//
//nolint:gochecknoglobals // injection seam for regression tests
var runProbe = probe

// Sample returns the local slot reading. The second result reports whether a
// reading was taken; telemetry keeps its last good snapshot on false instead of
// announcing an empty one (a wiped reading misroutes the cluster router).
func Sample() (Snapshot, bool) {
	return runProbe()
}
