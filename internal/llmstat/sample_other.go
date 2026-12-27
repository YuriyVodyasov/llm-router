//go:build !linux && !darwin

package llmstat

// probe is the platform stub for OSes without an integrated slot reader
// (notably Windows). The Linux reader is /proc-based (D-2), so off-Linux
// platforms report "no signal" and the occupied detector keeps its last good
// reading instead of treating this as "free".
func probe() (Snapshot, bool) {
	return Snapshot{}, false
}
