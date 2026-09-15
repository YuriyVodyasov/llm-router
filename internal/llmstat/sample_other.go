//go:build !linux && !darwin

package llmstat

// probe is the stub for OSes without an integrated slot reader (notably
// Windows): the Linux reader is /proc-based (D-2), so this reports "no signal"
// and the detector keeps its last good reading instead of "free".
func probe() (Snapshot, bool) {
	return Snapshot{}, false
}
