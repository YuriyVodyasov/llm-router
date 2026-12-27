//go:build linux

package llmstat

import (
	"context"
	"net/http"
	"os"
	"path"
	"strconv"
	"strings"
)

// probe is the Linux slot reader (D-5): it learns the local llama-server port
// from the parent process's /proc/<pid>/cmdline (D-2), probes /health for the
// "no slot available" busy signal (D-3), and optionally refines via /metrics
// slot counters (D-4). ok is false when no llama-server is found or any probe
// fails, so the caller keeps its last good reading.
func probe() (Snapshot, bool) {
	ports := FindLlamaServerPorts("/proc")
	if len(ports) == 0 {
		return Snapshot{}, false
	}

	client := &http.Client{}

	for _, port := range ports {
		busy, ok := HealthBusy(context.Background(), client, port)
		if !ok {
			continue
		}

		return Snapshot{SlotsBusy: busySlots(busy)}, true
	}

	return Snapshot{}, false
}

// busySlots renders a /health busy verdict into the slot count: a busy slot
// is one generating; the /health surface reports the verdict, not a count.
func busySlots(busy bool) int {
	if busy {
		return 1
	}

	return 0
}

const (
	// llamaServerBin is the runnable name of Ollama's local inference runner; its
	// port is learned from the parent process's /proc/<pid>/cmdline.
	llamaServerBin = "llama-server"

	// portFlag is the flag Ollama passes for the listen port. The fixed name
	// avoids the lookalikes "-c" (num_ctx) and "--host" (127.0.0.1).
	portFlag = "--port"
)

// FindLlamaServerPorts returns the listen ports of every local llama-server
// invocation, read from <root>/<pid>/cmdline. Read errors are skipped, not
// reported: an unreadable pid is "no server here", not a failure of the scan.
// The order of ports is undefined; callers must not rely on it.
func FindLlamaServerPorts(root string) []int {
	entries, err := os.ReadDir(root)
	if err != nil {
		return nil
	}

	ports := make([]int, 0, len(entries))

	for _, entry := range entries {
		pid := entry.Name()
		if !isPid(pid) {
			continue
		}

		cmdline, readErr := os.ReadFile(path.Join(root, pid, "cmdline"))
		if readErr != nil {
			continue
		}

		if port, ok := portFromCmdline(cmdline); ok {
			ports = append(ports, port)
		}
	}

	return ports
}

// isPid reports whether a /proc entry name is a numeric process id.
func isPid(name string) bool {
	if name == "" {
		return false
	}

	for _, b := range name {
		if b < '0' || b > '9' {
			return false
		}
	}

	return true
}

// portFromCmdline extracts the listen port of a llama-server invocation.
// ok is false for a non-llama-server process, a missing or unparseable port,
// or an out-of-range port.
func portFromCmdline(raw []byte) (int, bool) {
	fields := splitNULs(raw)
	if len(fields) == 0 || path.Base(fields[0]) != llamaServerBin {
		return 0, false
	}

	for i := 1; i < len(fields); i++ {
		if port, ok := parsePort(fields[i], nextArg(fields, i)); ok {
			return port, true
		}
	}

	return 0, false
}

// parsePort reads the port from a port-flag token in either spelling: attached
// (--port=NNNN) or detached (--port NNNN, via next). ok is false when arg is
// not a port flag or its value does not parse or is out of range.
func parsePort(arg, next string) (int, bool) {
	if name, value, attached := strings.Cut(arg, "="); attached {
		if name == portFlag {
			return readPort(value)
		}

		return 0, false
	}

	if arg == portFlag {
		return readPort(next)
	}

	return 0, false
}

// readPort parses a port string, reporting ok only when it parses and is in
// the valid TCP range.
func readPort(value string) (int, bool) {
	port, err := strconv.Atoi(value)
	if err != nil || !inPortRange(port) {
		return 0, false
	}

	return port, true
}

// nextArg returns the token following arg at index i, or "" if arg is last.
func nextArg(fields []string, i int) string {
	if i+1 < len(fields) {
		return fields[i+1]
	}

	return ""
}

// inPortRange reports whether port is a valid TCP port.
func inPortRange(port int) bool {
	const (
		minPort = 1
		maxPort = 65535
	)

	return port >= minPort && port <= maxPort
}

// splitNULs splits a NUL-separated cmdline. A trailing NUL yields a final
// empty field, which callers ignore; an empty input yields no fields.
func splitNULs(raw []byte) []string {
	if len(raw) == 0 {
		return nil
	}

	return strings.Split(string(raw), "\x00")
}
