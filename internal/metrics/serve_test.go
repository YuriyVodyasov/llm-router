package metrics

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestServeStopsOnContextCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())

	serveErrs := make(chan error, 1)
	go func() {
		serveErrs <- Serve(ctx, "127.0.0.1:0")
	}()

	cancel()

	select {
	case err := <-serveErrs:
		require.NoError(t, err)
	case <-time.After(3 * time.Second):
		t.Fatal("Serve did not return after context cancel")
	}
}
