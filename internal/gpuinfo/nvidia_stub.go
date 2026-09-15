//go:build linux && !nvml

package gpuinfo

// nvidiaDevices is a no-op unless built with -tags nvml; default builds stay
// cgo-free and see AMD/iGPU devices only.
func nvidiaDevices() ([]Device, error) {
	return nil, nil
}
