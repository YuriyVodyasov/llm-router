package llmstat

import (
	"strconv"
	"strings"
)

// llama.cpp slot-counter metric names (the /metrics refinement of ADR-002).
// These are the assumed surface of a llama.cpp-instrumented build; on a default
// build neither is present, so ParseSlots reports ok=false — a missing reading,
// not an error — and the caller keeps its last good snapshot.
const (
	metricSlotsTotal = "llama_slots_total"
	metricSlotsBusy  = "llama_slots_busy"
)

// ParseSlots reads the llama.cpp slot counters out of a Prometheus /metrics
// body, returning the busy and total slot counts. ok is false when neither
// counter is present, so a build without the surface reports "no signal" instead
// of wiping a last-good snapshot (keep-last-good, as gpuinfo). A present but
// unparseable value is skipped, not fatal.
func ParseSlots(text string) (int, int, bool) {
	var busy, total int

	// presence flags: ok is true when at least one counter was found.
	var haveBusy, haveTotal bool

	for line := range strings.SplitSeq(text, "\n") {
		name, value, parsed := parseMetricLine(line)
		if !parsed {
			continue
		}

		switch name {
		case metricSlotsTotal:
			total = int(value)
			haveTotal = true
		case metricSlotsBusy:
			busy = int(value)
			haveBusy = true
		}
	}

	return busy, total, haveBusy || haveTotal
}

// parseMetricLine reads a single Prometheus sample "name{labels} value" into its
// metric name and numeric value. Blank and comment lines, and lines without a
// trailing number, yield parsed=false.
func parseMetricLine(raw string) (string, float64, bool) {
	line := strings.TrimSpace(raw)
	if line == "" || line[0] == '#' {
		return "", 0, false
	}

	nameEnd := nameEndIndex(line)
	if nameEnd == 0 {
		return "", 0, false
	}

	fields := strings.Fields(line)
	if len(fields) == 0 {
		return "", 0, false
	}

	value, err := strconv.ParseFloat(fields[len(fields)-1], 64)
	if err != nil {
		return "", 0, false
	}

	return line[:nameEnd], value, true
}

// nameEndIndex returns the index of the first '{', space, or tab that ends a
// metric name, or len(line) when the name runs to the end of the line.
func nameEndIndex(line string) int {
	for i := range line {
		switch line[i] {
		case '{', ' ', '\t':
			return i
		}
	}

	return len(line)
}
