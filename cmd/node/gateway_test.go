package main

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestParseGatewayModels(t *testing.T) {
	tests := []struct {
		name    string
		value   string
		want    map[string]string
		wantErr bool
	}{
		{name: "empty yields empty map", value: "", want: map[string]string{}},
		{name: "spaces ignored", value: "  ", want: map[string]string{}},
		{
			name:  "single pair",
			value: "gpt=openai/gpt-4o",
			want:  map[string]string{"gpt": "openai/gpt-4o"},
		},
		{
			name:  "multiple pairs",
			value: "gpt=openai/gpt-4o,llama3.2:70b=llama3.1, qwen=Qwen/Qwen2.5",
			want: map[string]string{
				"gpt":          "openai/gpt-4o",
				"llama3.2:70b": "llama3.1",
				"qwen":         "Qwen/Qwen2.5",
			},
		},
		{name: "missing separator", value: "gpt4o", wantErr: true},
		{name: "empty ollama name", value: "=gpt-4o", wantErr: true},
		{name: "empty provider", value: "gpt=", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := parseGatewayModels(tt.value)

			if tt.wantErr {
				require.Error(t, err)

				return
			}

			require.NoError(t, err)
			require.Equal(t, tt.want, got)
		})
	}
}

func TestGatewayModelNamesSorted(t *testing.T) {
	models := map[string]string{
		"zeta":  "a",
		"alpha": "b",
		"mid":   "c",
	}

	got := gatewayModelNames(models)

	require.Equal(t, []string{"alpha", "mid", "zeta"}, got)
}

func TestGatewayModelNamesEmpty(t *testing.T) {
	require.Nil(t, gatewayModelNames(nil))
}
