package cluster

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/YuriyVodyasov/llm-router/internal/store"
)

func ev(t *testing.T, i int) store.RouteEvent {
	t.Helper()

	return store.RouteEvent{
		Time:   time.UnixMilli(int64(i)),
		Action: "local",
		Reason: "no-peers",
		Model:  "m",
		Target: "local",
	}
}

// TestEventLogDrainFlushesTail records that a decision enqueued just before stop
// is flushed to the store, even when the worker was started by drain itself.
func TestEventLogDrainFlushesTail(t *testing.T) {
	st := openTestStore(t)

	l := newEventLog(st)

	l.record(ev(t, 1))
	l.record(ev(t, 2))
	l.drain()

	list, err := st.Events(context.Background(), 10)
	require.NoError(t, err)
	require.Len(t, list, 2, "both events must survive drain")
	assert.Zero(t, l.dropped())
}

// TestEventLogDropsOnFullQueue checks that a saturated queue drops (and counts)
// rather than blocking the producer, so the hot path never stalls.
func TestEventLogDropsOnFullQueue(t *testing.T) {
	st := openTestStore(t)

	l := newEventLog(st)
	l.flushN = 10_000 // never batch-flush during this test

	// Fill the bounded queue to capacity; further records must drop.
	for i := range DefaultEventQueueSize {
		l.record(ev(t, i))
	}

	for i := range 10 {
		l.record(ev(t, 10_000+i))
	}

	assert.Equal(t, uint64(10), l.dropped())
}

// TestEventLogFlushesAtBatchSize checks that reaching flushN persists the batch
// without waiting for the tick or drain.
func TestEventLogFlushesAtBatchSize(t *testing.T) {
	st := openTestStore(t)

	l := newEventLog(st)
	l.flushN = 3
	l.flushTick = time.Hour // tick never fires; only the batch threshold matters

	l.run()
	defer l.drain()

	for i := range 3 {
		l.record(ev(t, i))
	}

	require.Eventually(t, func() bool {
		list, err := st.Events(context.Background(), 10)
		require.NoError(t, err)

		return len(list) == 3
	}, 3*time.Second, 10*time.Millisecond)
}

// TestEventLogTickFlushesPartialBatch checks that an idle node still flushes a
// partial batch on the flush tick instead of holding the tail indefinitely.
func TestEventLogTickFlushesPartialBatch(t *testing.T) {
	st := openTestStore(t)

	l := newEventLog(st)
	l.flushN = 100
	l.flushTick = 20 * time.Millisecond

	l.run()
	defer l.drain()

	for i := range 3 {
		l.record(ev(t, i))
	}

	require.Eventually(t, func() bool {
		list, err := st.Events(context.Background(), 10)
		require.NoError(t, err)

		return len(list) == 3
	}, 3*time.Second, 10*time.Millisecond)
}
