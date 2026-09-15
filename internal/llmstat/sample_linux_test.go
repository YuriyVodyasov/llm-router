//go:build linux

package llmstat

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// writeProc lays out a fake /proc/<pid>/cmdline tree under dir for one
// process. NUL separates argv, mirroring the kernel's cmdline format.
func writeProc(t *testing.T, dir, pid string, argv []string) {
	t.Helper()

	procDir := filepath.Join(dir, pid)
	require.NoError(t, os.MkdirAll(procDir, 0o755))

	content := make([]byte, 0, len(argv)*2)
	for _, arg := range argv {
		content = append(content, []byte(arg)...)
		content = append(content, 0)
	}

	require.NoError(t, os.WriteFile(filepath.Join(procDir, "cmdline"), content, 0o644))
}

func TestFindLlamaServerPorts(t *testing.T) {
	cases := []struct {
		name   string
		procs  map[string][]string // pid -> argv
		want   []int
		useSet bool // compare as a set when true (order is undefined)
	}{
		{
			name:  "empty proc tree",
			procs: map[string][]string{},
			want:  []int{},
		},
		{
			name:  "detached port flag",
			procs: map[string][]string{"1234": {"llama-server", "--model", "x", "--port", "8080", "--host", "127.0.0.1"}},
			want:  []int{8080},
		},
		{
			name:  "attached port flag",
			procs: map[string][]string{"5678": {"llama-server", "--port=9000"}},
			want:  []int{9000},
		},
		{
			name:  "non numeric pid entries are skipped",
			procs: map[string][]string{"self": {"llama-server", "--port", "1"}, "net": {}},
			want:  []int{},
		},
		{
			name:  "non llama-server process is ignored",
			procs: map[string][]string{"42": {"ollama", "serve", "--port", "8080"}},
			want:  []int{},
		},
		{
			name:  "num_ctx flag is not the port",
			procs: map[string][]string{"77": {"llama-server", "--model", "x", "-c", "4096", "--port", "8080"}},
			want:  []int{8080},
		},
		{
			name:  "non-numeric port yields no signal",
			procs: map[string][]string{"77": {"llama-server", "--port", "notanumber"}},
			want:  []int{},
		},
		{
			name:  "out of range port yields no signal",
			procs: map[string][]string{"77": {"llama-server", "--port", "70000"}},
			want:  []int{},
		},
		{
			name: "multiple servers collect all ports",
			procs: map[string][]string{
				"100": {"llama-server", "--port", "8080"},
				"200": {"llama-server", "--port=8081"},
			},
			want:   []int{8080, 8081},
			useSet: true,
		},
		{
			name:  "missing cmdline is skipped",
			procs: map[string][]string{"99": {"llama-server"}},
			want:  []int{},
		},
		{
			name:  "empty argv with trailing NUL is empty",
			procs: map[string][]string{"99": {}},
			want:  []int{},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()

			for pid, argv := range tc.procs {
				writeProc(t, root, pid, argv)
			}

			got := FindLlamaServerPorts(root)
			if tc.useSet {
				assert.ElementsMatch(t, tc.want, got, "ports")

				return
			}

			assert.Equal(t, tc.want, got, "ports")
		})
	}
}

func TestFindLlamaServerPortsMissingRoot(t *testing.T) {
	ports := FindLlamaServerPorts(filepath.Join(t.TempDir(), "no-such-proc"))

	assert.Nil(t, ports, "missing root is no signal, not an error")
}

func TestIsPid(t *testing.T) {
	cases := []struct {
		name string
		pid  string
		want bool
	}{
		{name: "numeric", pid: "1234", want: true},
		{name: "zero", pid: "0", want: true},
		{name: "non numeric", pid: "self", want: false},
		{name: "empty", pid: "", want: false},
		{name: "mixed", pid: "12x4", want: false},
		{name: "negative", pid: "-1", want: false},
		{name: "net", pid: "net", want: false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, isPid(tc.pid), "isPid(%q)", tc.pid)
		})
	}
}

func TestBusySlots(t *testing.T) {
	assert.Equal(t, 1, busySlots(true), "a busy verdict is one busy slot")
	assert.Equal(t, 0, busySlots(false), "a free verdict is zero busy slots")
}
