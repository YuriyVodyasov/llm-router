//go:build !linux && !darwin

package gpuinfo

// Sample is the platform stub for nodes with no integrated GPU reader
// (notably Windows). It keeps the node's last good summary instead of
// announcing an empty one; the cluster router must not treat a missing
// platform reader as "this node has a free GPU".
func Sample() (Summary, bool) {
	return Summarize(nil), false
}
