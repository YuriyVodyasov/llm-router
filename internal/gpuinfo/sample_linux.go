//go:build linux

package gpuinfo

// Sample returns every accelerator (AMD via sysfs, plus NVML under the nvml
// tag). ok is false when discovery failed so the caller keeps its last good
// summary — a wiped reading must not misroute the router onto a busy node.
func Sample() (Summary, bool) {
	amd, amdErr := amdDevices("/sys/class/drm")
	nv, nvErr := nvidiaDevices()

	devices := amd
	devices = append(devices, nv...)

	if amdErr != nil || nvErr != nil {
		return Summarize(nil), false
	}

	return Summarize(devices), true
}
