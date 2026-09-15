package quicx

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// stubConn satisfies Connection for tests that only store, never use,
// the connection; CloseWithError is overridden so Drop/CloseAll on fakes
// never reaches the nil embedded connection. cancel simulates the connection
// dying on its own (QUIC idle timeout, peer restart), which the cache's reap
// must observe and purge from the map.
type stubConn struct {
	Connection

	ctx context.Context //nolint:containedctx // test fake: ctx simulates the connection dying

	cancel context.CancelFunc
}

// newStubConn builds a stub whose lifetime the test controls via cancel.
func newStubConn() *stubConn {
	ctx, cancel := context.WithCancel(context.Background())

	return &stubConn{ctx: ctx, cancel: cancel}
}

func (s *stubConn) CloseWithError(quic.ApplicationErrorCode, string) error { return nil }

func (s *stubConn) Context() context.Context { return s.ctx }

// dialFuncHanging blocks until ctx dies, then returns ctx.Err().
func dialFuncHanging(dials *atomic.Int32) func(ctx context.Context, addr string) (Connection, error) {
	return func(ctx context.Context, _ string) (Connection, error) {
		dials.Add(1)

		<-ctx.Done()

		return nil, ctx.Err()
	}
}

// TestGetWaiterRetriesAfterInitiatorCanceled: when a shared dial dies with
// its initiator's canceled context, a waiter whose own context is alive must
// redial and succeed instead of inheriting the foreign cancellation.
func TestGetWaiterRetriesAfterInitiatorCanceled(t *testing.T) {
	cache := &ConnCache{
		mu:      sync.Mutex{},
		conns:   make(map[string]Connection),
		pending: make(map[string]*dialCall),
	}

	var dials atomic.Int32

	cache.dial = func(ctx context.Context, _ string) (Connection, error) {
		if dials.Add(1) == 1 {
			<-ctx.Done() // hang until the initiator's request dies

			return nil, ctx.Err()
		}

		return newStubConn(), nil // the retry dial succeeds
	}

	initiatorCtx, cancelInitiator := context.WithCancel(context.Background())

	type outcome struct {
		conn Connection
		err  error
	}

	initiator := make(chan outcome, 1)
	go func() {
		conn, err := cache.Get(initiatorCtx, "peer")
		initiator <- outcome{conn, err}
	}()

	// Park the initiator inside its (hanging) dial before the waiter joins,
	// so the roles are deterministic.
	require.Eventually(t, func() bool {
		cache.mu.Lock()
		defer cache.mu.Unlock()

		return cache.pending["peer"] != nil
	}, time.Second, time.Millisecond)

	waiter := make(chan outcome, 1)
	go func() {
		conn, err := cache.Get(context.Background(), "peer")
		waiter <- outcome{conn, err}
	}()

	cancelInitiator()

	got := <-initiator
	require.ErrorIs(t, got.err, context.Canceled)

	wres := <-waiter
	require.NoError(t, wres.err)
	require.NotNil(t, wres.conn)

	assert.EqualValues(t, 2, dials.Load(), "waiter must redial once on its own")
}

// TestGetNoRetryWhenCallerOwnCtxDead guards the retry rule: a caller whose
// own context is already done must fail fast, not burn a second dial.
func TestGetNoRetryWhenCallerOwnCtxDead(t *testing.T) {
	cache := &ConnCache{
		mu:      sync.Mutex{},
		conns:   make(map[string]Connection),
		pending: make(map[string]*dialCall),
	}

	var dials atomic.Int32

	cache.dial = dialFuncHanging(&dials)

	ctx, cancel := context.WithCancel(context.Background())

	errCh := make(chan error, 1)
	go func() {
		_, err := cache.Get(ctx, "peer")
		errCh <- err
	}()

	require.Eventually(t, func() bool {
		return dials.Load() == 1
	}, time.Second, time.Millisecond)

	cancel()

	select {
	case err := <-errCh:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(2 * time.Second):
		t.Fatal("Get did not return after own context cancel")
	}

	assert.EqualValues(t, 1, dials.Load(), "no second dial may run for a dead caller")
}

// TestLenReflectsCacheState: established connections are counted, dropped
// ones are not.
func TestLenReflectsCacheState(t *testing.T) {
	cache := &ConnCache{
		mu:      sync.Mutex{},
		conns:   make(map[string]Connection),
		pending: make(map[string]*dialCall),
	}

	var dials atomic.Int32

	cache.dial = func(_ context.Context, _ string) (Connection, error) {
		dials.Add(1)

		return newStubConn(), nil
	}

	_, err := cache.Get(context.Background(), "a")
	require.NoError(t, err)

	_, err = cache.Get(context.Background(), "b")
	require.NoError(t, err)

	assert.Equal(t, 2, cache.Len())

	cache.Drop("a")

	assert.Equal(t, 1, cache.Len(), "dropped connection must leave the cache")

	cache.CloseAll()

	assert.Equal(t, 0, cache.Len(), "CloseAll must empty the cache")
	assert.EqualValues(t, 2, dials.Load(), "each get must dial once")
}

// TestClosedConnectionLeavesCache: a connection that dies on its own — QUIC
// idle/keepalive giving up, peer restart or roam — must leave the cache map,
// or churn accumulates entries for dead addresses forever. The identity check
// must keep a fresh redial for the same addr untouched by the stale reaper.
func TestClosedConnectionLeavesCache(t *testing.T) {
	cache := &ConnCache{
		mu:      sync.Mutex{},
		conns:   make(map[string]Connection),
		pending: make(map[string]*dialCall),
	}

	var conn *stubConn
	var dials atomic.Int32

	cache.dial = func(_ context.Context, _ string) (Connection, error) {
		dials.Add(1)

		c := newStubConn()
		conn = c

		return c, nil
	}

	_, err := cache.Get(context.Background(), "roamer")
	require.NoError(t, err)

	_, err = cache.Get(context.Background(), "roamer")
	require.NoError(t, err)

	assert.Equal(t, 1, cache.Len(), "cached hit must not dial again")
	assert.EqualValues(t, 1, dials.Load())

	conn.cancel() // peer roams away; the connection eventually gives up

	require.Eventually(t, func() bool {
		return cache.Len() == 0
	}, time.Second, time.Millisecond, "a self-closed connection must be reaped from the cache")

	// The stale reaper must not remove a fresh dial for the same address.
	_, err = cache.Get(context.Background(), "roamer")
	require.NoError(t, err)
	require.Equal(t, 1, cache.Len(), "a fresh redial must stay cached")
	assert.EqualValues(t, 2, dials.Load())
}
