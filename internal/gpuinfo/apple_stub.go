//go:build darwin && !cgo

package gpuinfo

// appleDevices is a no-op unless built with cgo; the Metal/IORegistry backend
// needs Objective-C, so cgo-free builds report no Apple GPU.
func appleDevices() ([]Device, error) {
	return nil, nil
}
