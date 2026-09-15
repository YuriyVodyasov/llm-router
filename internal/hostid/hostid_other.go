//go:build !linux && !darwin

package hostid

// platformMachineID is unimplemented here; callers fail open.
func platformMachineID() string {
	return ""
}
