//go:build linux && !nvml

package gpuinfo

// nvidiaDevices is a no-op unless the binary was built with -tags nvml;
// default builds stay cgo-free (same policy as modernc.org/sqlite) and see
// AMD/iGPU devices only.
func nvidiaDevices() ([]Device, error) {
	return nil, nil
}
