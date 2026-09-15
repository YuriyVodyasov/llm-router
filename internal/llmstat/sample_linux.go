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

// probe is the Linux slot reader: it learns the llama-server port from the
// parent's /proc cmdline (D-2), probes /health for the busy signal (D-3), and
// optionally refines via /metrics (D-4). ok is false when no llama-server is
// found or a probe fails, so the caller keeps its last good reading.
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

func busySlots(busy bool) int {
	if busy {
		return 1
	}

	return 0
}

// llamaServerBin is Ollama's local inference runner; its port is learned from
// the parent's /proc/<pid>/cmdline.
const llamaServerBin = "llama-server"

// portFlag is the listen-port flag Ollama passes. The fixed name avoids the
// lookalikes "-c" (num_ctx) and "--host" (127.0.0.1), which would misread it.
const portFlag = "--port"

// FindLlamaServerPorts returns the listen ports of every local llama-server
// invocation from <root>/<pid>/cmdline; a root argument lets tests drive a fake
// tree. Read errors are skipped; the order of ports is undefined.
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

func readPort(value string) (int, bool) {
	port, err := strconv.Atoi(value)
	if err != nil || !inPortRange(port) {
		return 0, false
	}

	return port, true
}

func nextArg(fields []string, i int) string {
	if i+1 < len(fields) {
		return fields[i+1]
	}

	return ""
}

func inPortRange(port int) bool {
	const (
		minPort = 1
		maxPort = 65535
	)

	return port >= minPort && port <= maxPort
}

func splitNULs(raw []byte) []string {
	if len(raw) == 0 {
		return nil
	}

	return strings.Split(string(raw), "\x00")
}
