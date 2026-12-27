package cluster

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/YuriyVodyasov/llm-router/internal/metrics"
	"github.com/YuriyVodyasov/llm-router/internal/store"
)

const (
	// DefaultEventQueueSize bounds the async routing-history writer's queue; when
	// full, new events are dropped (counted) rather than blocking the request path.
	DefaultEventQueueSize = 256

	// defaultEventFlushInterval is the max dwell in the writer queue before a
	// partial batch is flushed, so an idle node does not hold events indefinitely.
	defaultEventFlushInterval = time.Second

	// defaultEventBatchSize is how many events accumulate before a batch flushes,
	// amortizing the per-append prune so the hot path pays for it rarely.
	defaultEventBatchSize = 128

	// flushTimeout bounds a single batched write; the per-flush context is built
	// fresh so a flush still completes after the lifecycle context is canceled.
	flushTimeout = 5 * time.Second
)

// eventLog is the async, drop-on-full routing-history writer. record is the
// non-blocking seam the ingress calls; a background worker drains the queue
// and flushes in batches so the hot path never touches the database.
//
//nolint:containedctx // the worker's own lifetime context; the writer is a long-lived loop
type eventLog struct {
	db *store.Store

	events chan store.RouteEvent

	drops  atomic.Uint64
	flushN int

	flushTick time.Duration

	startOnce sync.Once
	wg        sync.WaitGroup
	ctx       context.Context
	cancel    context.CancelFunc
}

// newEventLog builds a routing-history writer over db with an empty, bounded
// queue. The worker starts later with run so callers can enqueue first;
// drain stops it and flushes the tail.
func newEventLog(db *store.Store) *eventLog {
	ctx, cancel := context.WithCancel(context.Background())

	return &eventLog{ //nolint:exhaustruct_v5 // startOnce/wg are zero-valued
		db:        db,
		events:    make(chan store.RouteEvent, DefaultEventQueueSize),
		flushN:    defaultEventBatchSize,
		flushTick: defaultEventFlushInterval,
		ctx:       ctx,
		cancel:    cancel,
	}
}

// record enqueues an event without blocking: a full queue drops it (the
// routing history is a diagnostic convenience, not a correctness path) and
// counts the drop so saturation is observable. The background worker does the
// write.
func (l *eventLog) record(e store.RouteEvent) {
	select {
	case l.events <- e:
	default:
		l.drops.Add(1)
		metrics.RouteEventDrops.Inc()
	}
}

// dropped returns the number of events dropped on a full queue since Start.
func (l *eventLog) dropped() uint64 {
	return l.drops.Load()
}

// run starts the drain worker exactly once; it flushes a batch when it reaches
// flushN events or the flush interval elapses.
func (l *eventLog) run() {
	l.startOnce.Do(func() { l.wg.Go(l.loop) })
}

// drain stops the worker and waits for it to flush whatever remains, so it
// runs before the store closes. Safe to call when run was never called.
func (l *eventLog) drain() {
	l.run()
	l.cancel()

	l.wg.Wait()
}

func (l *eventLog) loop() {
	ticker := time.NewTicker(l.flushTick)
	defer ticker.Stop()

	var batch []store.RouteEvent

	for {
		select {
		case <-l.ctx.Done():
			// A stop may race a producer enqueuing its last event: drain the
			// buffered tail non-blockingly first so a decision made just before
			// stop is not lost. A producer starting after this point is dropped
			// (the diagnostic path, not correctness), which the drop counter covers.
			for {
				select {
				case e := <-l.events:
					batch = append(batch, e)
				default:
					l.flush(&batch)

					return
				}
			}

		case e := <-l.events:
			batch = append(batch, e)

			if len(batch) >= l.flushN {
				l.flush(&batch)
			}

		case <-ticker.C:
			l.flush(&batch)
		}
	}
}

// flush persists the collected batch and resets it; an empty batch is a no-op.
func (l *eventLog) flush(batch *[]store.RouteEvent) {
	if len(*batch) == 0 {
		return
	}

	ctx, cancel := context.WithTimeout(context.WithoutCancel(l.ctx), flushTimeout)
	defer cancel()

	err := l.db.AppendAndPruneBatch(ctx, *batch)
	*batch = (*batch)[:0]

	if err != nil {
		slog.Warn("cluster: flush routing events", "error", err)
	}
}
