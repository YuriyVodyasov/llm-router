//go:build darwin

package hostid

import (
	"context"
	"os/exec"
	"strings"
)

// platformMachineID extracts the IOPlatformUUID via ioreg — pure exec, no
// cgo, consistent with the cgo-free default build policy.
func platformMachineID() string {
	out, err := exec.CommandContext(context.Background(), "ioreg", "-rd1", "-c", "IOPlatformExpertDevice").Output()
	if err != nil {
		return ""
	}

	for line := range strings.SplitSeq(string(out), "\n") {
		if idx := strings.Index(line, "IOPlatformUUID"); idx >= 0 {
			if eq := strings.Index(line[idx:], "="); eq >= 0 {
				val := strings.Trim(strings.TrimSpace(line[idx+eq+1:]), `"`)
				if val != "" {
					return val
				}
			}
		}
	}

	return ""
}
