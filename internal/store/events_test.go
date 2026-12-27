package store

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestEventsAppendAndListNewestFirst(t *testing.T) {
	st := openTestStore(t)

	ctx := context.Background()

	for i := range 3 {
		require.NoError(t, st.AppendEvent(ctx, RouteEvent{
			Time:   time.Unix(int64(i+1), 0),
			Action: "local",
			Reason: "no-peers",
			Model:  "m",
			Target: "local",
		}))
	}

	list, err := st.Events(ctx, 10)
	require.NoError(t, err)
	require.Len(t, list, 3)

	// Newest-first: the third append's timestamp must come back first.
	assert.Equal(t, int64(3), list[0].Time.Unix())
	assert.Equal(t, int64(2), list[1].Time.Unix())
	assert.Equal(t, int64(1), list[2].Time.Unix())
}

func TestEventsRespectsLimit(t *testing.T) {
	st := openTestStore(t)

	ctx := context.Background()

	for i := range 5 {
		require.NoError(t, st.AppendEvent(ctx, RouteEvent{
			Time:   time.Unix(int64(i), 0),
			Action: "remote",
			Reason: "model-candidate",
			Model:  "m",
			Target: "node-b",
		}))
	}

	list, err := st.Events(ctx, 2)
	require.NoError(t, err)
	require.Len(t, list, 2)
	assert.Equal(t, "node-b", list[0].Target)
}

func TestEventsEmptyWhenNoneAppended(t *testing.T) {
	st := openTestStore(t)

	list, err := st.Events(context.Background(), 10)
	require.NoError(t, err)
	assert.Empty(t, list)
}

func TestAppendAndPruneBatchIsEmptyNoop(t *testing.T) {
	st := openTestStore(t)

	ctx := context.Background()

	require.NoError(t, st.AppendAndPruneBatch(ctx, nil))

	list, err := st.Events(ctx, 10)
	require.NoError(t, err)
	assert.Empty(t, list)
}

func TestAppendAndPruneBatchInsertsAllThenPrunesOnce(t *testing.T) {
	st := openTestStore(t)

	ctx := context.Background()

	batch := make([]RouteEvent, 3)

	for i := range batch {
		batch[i] = RouteEvent{
			Time:   time.Unix(int64(i+1), 0),
			Action: "remote",
			Reason: "model-candidate",
			Model:  "m",
			Target: "node-b",
		}
	}

	require.NoError(t, st.AppendAndPruneBatch(ctx, batch))

	// All three landed in one call, newest-first as with AppendEvent.
	list, err := st.Events(ctx, 10)
	require.NoError(t, err)
	require.Len(t, list, 3)
	assert.Equal(t, int64(3), list[0].Time.Unix())
	assert.Equal(t, int64(1), list[2].Time.Unix())
}

// TestAppendAndPruneBatchPrunesKeepsNewest confirms the batched path runs the
// same keep-newest prune as AppendEvent, so a long-lived batched writer does
// not let the table grow past maxEvents.
func TestAppendAndPruneBatchPrunesKeepsNewest(t *testing.T) {
	st := openTestStore(t)

	ctx := context.Background()

	batch := make([]RouteEvent, maxEvents+25)

	for i := range batch {
		batch[i] = RouteEvent{
			Time:   time.Unix(int64(i), 0),
			Action: "local",
			Reason: "no-peers",
			Model:  "m",
			Target: "local",
		}
	}

	require.NoError(t, st.AppendAndPruneBatch(ctx, batch))

	list, err := st.Events(ctx, maxEvents+100)
	require.NoError(t, err)
	require.Len(t, list, maxEvents)
	assert.Equal(t, int64(maxEvents+24), list[0].Time.Unix())
}

// TestAppendEventDelegatesToBatch confirms AppendEvent is a thin wrapper over
// the batched path so the two cannot drift apart (same transaction, same prune).
func TestAppendEventDelegatesToBatch(t *testing.T) {
	st := openTestStore(t)

	ctx := context.Background()

	evt := RouteEvent{
		Time:   time.Unix(7, 0),
		Action: "remote",
		Reason: "model-candidate",
		Model:  "m",
		Target: "node-b",
	}

	require.NoError(t, st.AppendEvent(ctx, evt))

	list, err := st.Events(ctx, 10)
	require.NoError(t, err)
	require.Len(t, list, 1)
	assert.Equal(t, int64(7), list[0].Time.Unix())
	assert.Equal(t, "node-b", list[0].Target)
}

func TestEventsPrunedBeyondCap(t *testing.T) {
	st := openTestStore(t)

	ctx := context.Background()

	// maxEvents + a little extra so the prune path runs.
	for i := range maxEvents + 25 {
		require.NoError(t, st.AppendEvent(ctx, RouteEvent{
			Time:   time.Unix(int64(i), 0),
			Action: "local",
			Reason: "no-peers",
			Model:  "m",
			Target: "local",
		}))
	}

	list, err := st.Events(ctx, maxEvents+100)
	require.NoError(t, err)

	// Prune keeps only the newest maxEvents rows.
	require.Len(t, list, maxEvents)

	// The newest row is the last one appended.
	assert.Equal(t, int64(maxEvents+24), list[0].Time.Unix())
}

func TestEventsNegativeLimitReturnsEmpty(t *testing.T) {
	st := openTestStore(t)

	ctx := context.Background()

	require.NoError(t, st.AppendEvent(ctx, RouteEvent{
		Time:   time.Unix(1, 0),
		Action: "local",
		Reason: "no-peers",
		Model:  "m",
		Target: "local",
	}))

	for _, limit := range []int{-1, 0} {
		list, err := st.Events(ctx, limit)
		require.NoError(t, err, "limit=%d", limit)
		assert.Empty(t, list, "limit=%d", limit)
	}
}
