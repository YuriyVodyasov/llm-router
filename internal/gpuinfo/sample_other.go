//go:build !linux && !darwin

package gpuinfo

// Sample is the stub for platforms with no GPU reader; it reports failure so a
// missing reader is never mistaken for a free GPU (caller keeps last good).
func Sample() (Summary, bool) {
	return Summarize(nil), false
}
