//go:build darwin

package llmstat

// probe is the macOS stub: the slot reader is /proc-based (D-2) and therefore
// Linux-only, so off-Linux platforms report "no signal" and the occupied
// detector keeps its last good reading instead of treating this as "free".
func probe() (Snapshot, bool) {
	return Snapshot{}, false
}
