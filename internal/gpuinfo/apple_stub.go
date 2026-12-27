//go:build darwin && !cgo

package gpuinfo

// appleDevices is a no-op unless the binary was built with cgo enabled; the
// Metal/IORegistry backend needs Objective-C and its frameworks, so cgo-free
// builds (e.g. cross-compiled from Linux) report no Apple GPU — same policy as
// nvidiaDevices without the nvml tag.
func appleDevices() ([]Device, error) {
	return nil, nil
}
