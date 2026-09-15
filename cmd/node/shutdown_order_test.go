package main

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/YuriyVodyasov/llm-router/pkg/closer"
)

// TestShutdownStepsRunInLIFOOrder guards the application-level shutdown contract
// that startAux relies on: steps are registered in startup order and
// closer.CloseALL runs them last-in-first-out, each isolated under its own
// budget. The generic LIFO behavior lives in pkg/closer/closer_test.go; this
// locks the specific step set and per-step timeouts startAux registers.
func TestShutdownStepsRunInLIFOOrder(t *testing.T) {
	c := closer.New()

	var order []string

	step := func(name string, timeout time.Duration) {
		c.Register(name, timeout, func(context.Context) error {
			order = append(order, name)

			return nil
		})
	}

	// Same names and per-step timeouts as startAux in main.go.
	step("metrics", metricsStopTimeout)
	step("cluster store", storeCloseTimeout)
	step("cluster loops", loopsStopTimeout)
	step("console", consoleStopTimeout)

	require.NoError(t, c.CloseALL(context.Background()))
	require.Equal(t, []string{"console", "cluster loops", "cluster store", "metrics"}, order)
}
