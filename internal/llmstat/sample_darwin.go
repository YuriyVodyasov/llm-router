//go:build darwin

package llmstat

// probe is the macOS stub: the slot reader is /proc-based (D-2) and
// Linux-only, so this reports "no signal" and the detector keeps its last
// good reading instead of treating it as "free".
func probe() (Snapshot, bool) {
	return Snapshot{}, false
}
