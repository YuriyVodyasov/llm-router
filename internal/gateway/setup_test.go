package gateway_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/YuriyVodyasov/llm-router/internal/gateway"
)

func TestParseModels(t *testing.T) {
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
			got, err := gateway.ParseModels(tt.value)

			if tt.wantErr {
				require.Error(t, err)

				return
			}

			require.NoError(t, err)
			require.Equal(t, tt.want, got)
		})
	}
}

func TestModelNamesSorted(t *testing.T) {
	models := map[string]string{
		"zeta":  "a",
		"alpha": "b",
		"mid":   "c",
	}

	got := gateway.ModelNames(models)

	require.Equal(t, []string{"alpha", "mid", "zeta"}, got)
}

func TestModelNamesEmpty(t *testing.T) {
	require.Nil(t, gateway.ModelNames(nil))
}

func TestBuildSetupDisabled(t *testing.T) {
	got, err := gateway.BuildSetup(false, "", "", "")

	require.NoError(t, err)
	require.Nil(t, got.Handler)
	require.Nil(t, got.Models)
}

func TestBuildSetupRequiresBaseURL(t *testing.T) {
	t.Setenv("GATEWAY_API_KEY", "sk-test")

	_, err := gateway.BuildSetup(true, "", "gpt=gpt-4o", "")

	require.Error(t, err)
	require.Contains(t, err.Error(), "base URL")
}
