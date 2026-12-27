//go:build darwin

package gpuinfo

// Sample returns every Apple Silicon accelerator this node exposes via
// Metal/IORegistry (same source as nvtop's extract_gpuinfo_apple.m). The
// second result reports whether discovery succeeded; telemetry keeps its
// last good summary on failure instead of announcing an empty one.
func Sample() (Summary, bool) {
	devices, err := appleDevices()
	if err != nil {
		return Summarize(nil), false
	}

	return Summarize(devices), true
}
