package store

import (
	"context"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestStoreTransactionsTakeWriteLockAtBegin pins the P1-E fix at the seam that
// actually prevents the loss: an explicit transaction must take the write lock
// at BEGIN (_txlock=immediate), not promote a read snapshot on its first write.
//
// The probe is a write from a second connection while the transaction is still
// empty. With BEGIN IMMEDIATE it blocks on the lock (and here hits the short
// deadline); with a plain deferred BEGIN the probe succeeds — and a merge doing
// read-then-write would later die with SQLITE_BUSY_SNAPSHOT (517), which
// busy_timeout does not retry, silently dropping the batch.
func TestStoreTransactionsTakeWriteLockAtBegin(t *testing.T) {
	st := openTestStore(t)

	// A second connection is what makes the lock state observable.
	st.db.SetMaxOpenConns(2)

	ctx := context.Background()

	tx, err := st.db.BeginTx(ctx, nil)
	require.NoError(t, err)

	defer func() { _ = tx.Rollback() }()

	conn, err := st.db.Conn(ctx)
	require.NoError(t, err)

	defer func() { _ = conn.Close() }()

	// Keep the probe short: the default busy_timeout would make it wait 5s.
	_, err = conn.ExecContext(ctx, `PRAGMA busy_timeout = 200`)
	require.NoError(t, err)

	_, err = conn.ExecContext(ctx,
		`INSERT INTO settings (key, value, version, writer, updated_at) VALUES ('probe', 'v', 1, 'test', 0)`)
	require.Error(t, err, "the write lock must already be held by the open transaction")

	// The write really was blocked, not merely failed: nothing landed.
	require.NoError(t, tx.Rollback())

	_, found, err := st.GetSetting(ctx, "probe")
	require.NoError(t, err)
	require.False(t, found, "the blocked probe must not have written the row")
}

// TestMergeRemoteSettingNoBatchLossUnderPool is the P1-E stress companion: with
// a connection pool above one, a burst of concurrent merges must apply without
// a single error.
//
// It is NOT the regression test on its own — the window between a deferred
// transaction's read and its write is microseconds wide, so this test can pass
// even with the bug present (the deterministic lock probe above carries the
// regression weight). It stays as a broad concurrency check over the merge
// path: any future change that reintroduces a failing transaction, a lost
// update or an ordering inversion under contention shows up here.
//
// The bug it guards against: a DEFERRED transaction reads the current row and
// only then takes the write lock, upgrading a read snapshot into a write
// transaction. When another connection committed in between, SQLite answers
// SQLITE_BUSY_SNAPSHOT (517) — and busy_timeout does NOT retry that, it is not
// "database is locked" but "the snapshot you read is stale". The whole batch
// was then dropped with an error the caller (a control-stream hook) only logs,
// so the setting silently failed to converge.
func TestMergeRemoteSettingNoBatchLossUnderPool(t *testing.T) {
	st := openTestStore(t)

	// Lift the MaxOpenConns=1 crutch: the loss only happens with real
	// concurrency against the same on-disk database.
	st.db.SetMaxOpenConns(4)

	const (
		writers = 8
		merges  = 120
	)

	ctx := context.Background()
	errs := make(chan error, writers*merges)

	var wg sync.WaitGroup

	for w := range writers {
		wg.Go(func() {
			for i := range merges {
				// Stamps increase across every writer, so each merge wins its
				// turn and must actually reach the table: a lost transaction is
				// the only way an error can appear.
				stamp := time.Unix(0, 1700000000000000000+int64(w*merges+i))

				_, err := st.MergeRemoteSetting(ctx, Setting{
					Key:       "contended",
					Value:     strconv.Itoa(i),
					Version:   1,
					Writer:    strconv.Itoa(w),
					UpdatedAt: stamp,
				})
				if err != nil {
					errs <- err
				}
			}
		})
	}

	wg.Wait()
	close(errs)

	failures := make([]error, 0, writers*merges)
	for err := range errs {
		failures = append(failures, err)
	}

	require.Empty(t, failures, "no merge may be lost to SQLITE_BUSY/BUSY_SNAPSHOT")

	row, found, err := st.GetSetting(ctx, "contended")
	require.NoError(t, err)
	require.True(t, found)
	assert.Equal(t, strconv.Itoa(merges-1), row.Value, "the last writer's value must survive")
}
