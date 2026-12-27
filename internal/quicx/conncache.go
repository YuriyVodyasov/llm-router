package quicx

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"sync"

	"github.com/quic-go/quic-go"
)

// Conn is the subset of the quic-go connection the cache and its consumers
// use. quic-go collapsed its Connection interface into the concrete *Conn
// struct (v0.62); a narrow local interface keeps Drop/CloseAll/reapClosed
// testable against fakes and isolates the cache from quic-go's churn.
type Conn interface {
	Context() context.Context
	CloseWithError(code quic.ApplicationErrorCode, desc string) error
	OpenStreamSync(ctx context.Context) (*quic.Stream, error)
}

// ConnCache caches one QUIC connection per peer address — the whole "pool"
// for a peer, since a single QUIC connection multiplexes unlimited streams.
// Control streams (membership.Syncer) and data streams (ingress) share one
// instance per node.
type ConnCache struct {
	mu      sync.Mutex
	conns   map[string]Conn
	pending map[string]*dialCall // single-flight: concurrent Gets share one dial

	// dial establishes a QUIC connection; a field so tests can simulate hanging or failing dials.
	dial func(ctx context.Context, addr string) (Conn, error)

	// OnDial observes a finished dial attempt (fail=true on error); nil disables.
	OnDial func(fail bool)
	// OnDrop observes a cached connection discarded via Drop; nil disables.
	OnDrop func()
}

// dialCall is an in-flight dial shared by all goroutines asking for the same address; res is written before done
// closes.
type dialCall struct {
	done chan struct{}
	conn Conn
	err  error
}

// NewConnCache builds a cache dialing with the given client mTLS config and
// the standard tunnel quic config (shared with the listener side). The client
// side fixes allow0RTT=false: quic-go only acts on Allow0RTT on the server;
// a dialer's early-data attempt is driven by its session ticket instead.
func NewConnCache(tlsCfg *tls.Config, enableQlog bool) *ConnCache {
	return &ConnCache{
		mu:      sync.Mutex{},
		conns:   make(map[string]Conn),
		pending: make(map[string]*dialCall),
		OnDial:  nil, // optional observers, wired by the owner
		OnDrop:  nil,
		dial: func(ctx context.Context, addr string) (Conn, error) {
			return DialQUIC(ctx, addr, tlsCfg, QuicConfig(enableQlog, false))
		},
	}
}

// Get returns the cached connection or dials a new one. Concurrent callers
// wait for a single shared dial. If that dial failed because its initiator's
// request died (context canceled), a live caller retries once on its own
// behalf instead of inheriting someone else's cancellation.
func (c *ConnCache) Get(ctx context.Context, addr string) (Conn, error) {
	conn, err := c.getOnce(ctx, addr)
	if err != nil && errors.Is(err, context.Canceled) && ctx.Err() == nil {
		return c.getOnce(ctx, addr)
	}

	return conn, err
}

// Drop discards the cached connection for addr and closes it so the next Get
// redials from scratch. Any consumer observing a broken exchange may call it —
// control and data planes share the cache, so one drop heals both.
func (c *ConnCache) Drop(addr string) {
	c.mu.Lock()
	conn := c.conns[addr]
	delete(c.conns, addr)
	c.mu.Unlock()

	if conn != nil {
		_ = conn.CloseWithError(0, "dropped")
	}

	if c.OnDrop != nil {
		c.OnDrop()
	}
}

// CloseAll tears down every cached connection; used on shutdown after
// in-flight exchanges drained. Idempotent.
func (c *ConnCache) CloseAll() {
	c.mu.Lock()
	defer c.mu.Unlock()

	for addr, conn := range c.conns {
		_ = conn.CloseWithError(0, "shutting down")

		delete(c.conns, addr)
	}
}

// Len reports how many peer connections are cached.
func (c *ConnCache) Len() int {
	c.mu.Lock()
	defer c.mu.Unlock()

	return len(c.conns)
}

// reapClosed removes the map entry once the connection dies on its own —
// anything but an explicit Drop. Without it, churn would accumulate entries
// for long-dead connections forever. Drop/CloseAll delete the entry first,
// so the identity check makes this a no-op there and it never double-closes
// or re-fires OnDrop.
func (c *ConnCache) reapClosed(addr string, conn Conn) {
	<-conn.Context().Done()

	c.mu.Lock()
	if c.conns[addr] == conn {
		delete(c.conns, addr)
	}
	c.mu.Unlock()
}

// getOnce is the single-flight core of Get: it returns the cached connection,
// waits for the shared in-flight dial, or becomes the initiator itself. The
// OnDial hook fires only on a real dial — cached hits stay silent.
func (c *ConnCache) getOnce(ctx context.Context, addr string) (Conn, error) {
	c.mu.Lock()

	if conn := c.conns[addr]; conn != nil {
		c.mu.Unlock()

		return conn, nil
	}

	if call := c.pending[addr]; call != nil {
		c.mu.Unlock()

		select {
		case <-call.done:
		case <-ctx.Done():
			return nil, fmt.Errorf("wait for dial %s: %w", addr, ctx.Err())
		}

		if call.err != nil {
			return nil, fmt.Errorf("shared dial %s: %w", addr, call.err)
		}

		return call.conn, nil
	}

	call := &dialCall{done: make(chan struct{})} //nolint:exhaustruct_v5 // conn/err are filled before done closes
	c.pending[addr] = call
	c.mu.Unlock()

	call.conn, call.err = c.dial(ctx, addr)
	fail := call.err != nil

	c.mu.Lock()
	delete(c.pending, addr)

	if call.err == nil {
		c.conns[addr] = call.conn

		go c.reapClosed(addr, call.conn)
	}
	c.mu.Unlock()

	close(call.done)

	if c.OnDial != nil {
		c.OnDial(fail)
	}

	if call.err != nil {
		return nil, fmt.Errorf("dial peer %s: %w", addr, call.err)
	}

	return call.conn, nil
}
