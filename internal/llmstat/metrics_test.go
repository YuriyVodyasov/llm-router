package llmstat

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestParseSlots(t *testing.T) {
	tests := []struct {
		name      string
		text      string
		wantBusy  int
		wantTotal int
		wantOK    bool
	}{
		{
			name:      "busy and total present",
			text:      "llama_slots_total 8\nllama_slots_busy 3\n",
			wantBusy:  3,
			wantTotal: 8,
			wantOK:    true,
		},
		{
			name:      "labeled samples are read",
			text:      "llama_slots_total{build=\"cuda\"} 8\nllama_slots_busy 3\n",
			wantBusy:  3,
			wantTotal: 8,
			wantOK:    true,
		},
		{
			name:      "float values truncate toward zero",
			text:      "llama_slots_busy 2.0\nllama_slots_total 4.0\n",
			wantBusy:  2,
			wantTotal: 4,
			wantOK:    true,
		},
		{
			name:      "only busy present",
			text:      "llama_slots_busy 1\n",
			wantBusy:  1,
			wantTotal: 0,
			wantOK:    true,
		},
		{
			name:   "no slot metrics is no signal",
			text:   "llama_prompt_eval_count 100\nllama_tokens_per_second 12.5\n",
			wantOK: false,
		},
		{
			name:   "empty body is no signal",
			text:   "",
			wantOK: false,
		},
		{
			name:     "comment and blank lines are ignored",
			text:     "# HELP llama_slots_busy busy slots\n# TYPE llama_slots_busy gauge\n\nllama_slots_busy 1\n",
			wantBusy: 1,
			wantOK:   true,
		},
		{
			name:   "non-numeric value is skipped",
			text:   "llama_slots_busy notanumber\n",
			wantOK: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			busy, total, ok := ParseSlots(tt.text)

			assert.Equal(t, tt.wantBusy, busy, "busy")
			assert.Equal(t, tt.wantTotal, total, "total")
			assert.Equal(t, tt.wantOK, ok, "ok")
		})
	}
}
