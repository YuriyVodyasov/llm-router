package llmstat

import (
	"strconv"
	"strings"
)

// llama.cpp slot-counter names (/metrics refinement of ADR-002), absent on
// default builds; a missing reading reports ok=false, not an error.
const (
	metricSlotsTotal = "llama_slots_total"
	metricSlotsBusy  = "llama_slots_busy"
)

// ParseSlots reads the llama.cpp slot counters out of a /metrics body. ok is
// false when neither counter is present, so a build without the surface keeps
// its last good snapshot; unparseable values are skipped, not fatal.
func ParseSlots(text string) (int, int, bool) {
	var busy, total int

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

func nameEndIndex(line string) int {
	for i := range line {
		switch line[i] {
		case '{', ' ', '\t':
			return i
		}
	}

	return len(line)
}
