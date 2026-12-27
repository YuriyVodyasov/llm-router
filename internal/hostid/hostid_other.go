//go:build !linux && !darwin

package hostid

// platformMachineID has no implementation for this platform; callers fail
// open (no boot-time binding, runtime detection still applies).
func platformMachineID() string {
	return ""
}
