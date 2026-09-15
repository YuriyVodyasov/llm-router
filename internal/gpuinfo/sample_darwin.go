//go:build darwin

package gpuinfo

// Sample reads Apple Silicon via Metal/IORegistry; ok is false on failure so
// telemetry keeps its last good summary instead of announcing an empty one.
func Sample() (Summary, bool) {
	devices, err := appleDevices()
	if err != nil {
		return Summarize(nil), false
	}

	return Summarize(devices), true
}
