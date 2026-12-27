//go:build linux

package gpuinfo

// Sample returns every supported accelerator on this node: AMD amdgpu cards
// from sysfs plus (with the nvml build tag) NVML devices. The second result
// reports whether the discovery pass succeeded; a discovery failure is signaled
// so the caller can keep its last good summary instead of announcing an empty
// one (a wiped GPU reading misroutes the cluster router onto a node that is in
// fact busy).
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
