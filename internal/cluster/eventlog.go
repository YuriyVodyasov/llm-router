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

// DefaultEventQueueSize bounds the routing-history writer's queue; a full queue
// drops events (counted) so the request path never blocks.
const DefaultEventQueueSize = 256

const defaultEventFlushInterval = time.Second

const defaultEventBatchSize = 128

// flushTimeout bounds a single batched write; the fresh context lets a flush
// finish even after the lifecycle context is canceled.
const flushTimeout = 5 * time.Second

// eventLog is the async, drop-on-full routing-history writer. A background
// worker drains and flushes in batches so the hot path never touches the DB.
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

// newEventLog builds the routing-history writer over db. The worker starts
// later with run; drain stops it and flushes the tail.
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

// record enqueues an event without blocking; a full queue drops (and counts)
// it so saturation is observable. The background worker does the write.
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

// run starts the drain worker exactly once.
func (l *eventLog) run() {
	l.startOnce.Do(func() { l.wg.Go(l.loop) })
}

// drain stops the worker and waits for it to flush whatever remains; it runs
// before the store closes. Safe when run was never called.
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
			// stop is not lost; later producers are dropped (counted).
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
