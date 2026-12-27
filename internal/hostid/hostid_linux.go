//go:build linux

package hostid

import (
	"os"
	"strings"
)

// platformMachineID reads the systemd machine id, falling back to the D-Bus
// copy. Both are stable across reboots; image-based clones keep the value,
// which is exactly what the boot-time binding is built to catch.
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
