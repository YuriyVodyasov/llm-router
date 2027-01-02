package app

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestStartConsoleEmptyAddr: an empty console address disables the console and
// yields no stopper — the node is never touched.
func TestStartConsoleEmptyAddr(t *testing.T) {
	require.Nil(t, startConsole(context.Background(), nil, "", nil, "", ""))
}
