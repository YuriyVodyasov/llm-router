package closer_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/YuriyVodyasov/llm-router/pkg/closer"
)

// Test timeouts and budgets are kept tiny: these tests exercise ordering and
// cancellation logic, not real I/O.
const (
	testStepTimeout = 100 * time.Millisecond
	testHangTimeout = 30 * time.Millisecond
)

func TestCloseALL_RunsInLIFOOrder(t *testing.T) {
	var order []string

	c := closer.New()
	c.Register("first", testStepTimeout, func(context.Context) error {
		order = append(order, "first")

		return nil
	})
	c.Register("second", testStepTimeout, func(context.Context) error {
		order = append(order, "second")

		return nil
	})
	c.Register("third", testStepTimeout, func(context.Context) error {
		order = append(order, "third")

		return nil
	})

	require.NoError(t, c.CloseALL(context.Background()))
	require.Equal(t, []string{"third", "second", "first"}, order)
}

func TestCloseALL_ErrorDoesNotStopRemainingSteps(t *testing.T) {
	var ranAfterFailure atomic.Bool

	c := closer.New()
	c.Register("ok-last", testStepTimeout, func(context.Context) error {
		ranAfterFailure.Store(true)

		return nil
	})
	c.Register("boom", testStepTimeout, func(context.Context) error {
		return errors.New("disk on fire")
	})

	err := c.CloseALL(context.Background())
	require.Error(t, err)
	require.Contains(t, err.Error(), "boom")
	require.True(t, ranAfterFailure.Load(), "a failing step must not abort the rest")
}

func TestCloseALL_PerResourceTimeoutExpires(t *testing.T) {
	released := make(chan struct{})

	c := closer.New()
	// The hung step gets its own tiny budget; the deadline must hit it without
	// leaking into the next step's context.
	c.Register("hung", testHangTimeout, func(ctx context.Context) error {
		<-ctx.Done()

		close(released)

		return ctx.Err()
	})
	c.Register("after-hung", testStepTimeout, func(ctx context.Context) error {
		return ctx.Err()
	})

	err := c.CloseALL(context.Background())
	require.ErrorIs(t, err, context.DeadlineExceeded)

	select {
	case <-released:
	default:
		t.Fatal("the hung step never observed its own deadline")
	}
}

func TestCloseALL_IsIdempotent(t *testing.T) {
	var calls atomic.Int32

	c := closer.New()
	c.Register("once", testStepTimeout, func(context.Context) error {
		calls.Add(1)

		return nil
	})

	ctx := context.Background()

	require.NoError(t, c.CloseALL(ctx))
	require.NoError(t, c.CloseALL(ctx))
	require.Equal(t, int32(1), calls.Load(), "second CloseALL must be a no-op")
}

func TestCloseALL_EmptyRegistryIsNilError(t *testing.T) {
	c := closer.New()

	require.NoError(t, c.CloseALL(context.Background()))
}

func TestCloseALL_ConcurrentCallersRunOnce(t *testing.T) {
	var calls atomic.Int32

	c := closer.New()
	c.Register("guarded", testStepTimeout, func(context.Context) error {
		calls.Add(1)

		return nil
	})

	const callers = 8

	var wg sync.WaitGroup

	wg.Add(callers)

	for range callers {
		go func() {
			defer wg.Done()

			_ = c.CloseALL(context.Background())
		}()
	}

	wg.Wait()
	require.Equal(t, int32(1), calls.Load())
}
