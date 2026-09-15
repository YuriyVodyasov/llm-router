//go:build linux

package hostid

import (
	"os"
	"strings"
)

// platformMachineID reads the systemd (then D-Bus) machine id, stable across
// reboots; image clones keep it, which is what boot-time binding catches.
func platformMachineID() string {
	for _, path := range []string{"/etc/machine-id", "/var/lib/dbus/machine-id"} {
		raw, err := os.ReadFile(path)
		if err != nil {
			continue
		}

		if trimmed := strings.TrimSpace(string(raw)); trimmed != "" {
			return trimmed
		}
	}

	return ""
}
