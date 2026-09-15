package quicx

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"sync"
)

// ConnCache caches one QUIC connection per peer address. Control and data
// streams share one instance so a full mesh holds N-1 connections per node.
type ConnCache struct {
	mu      sync.Mutex
	conns   map[string]Connection
	pending map[string]*dialCall

	dial func(ctx context.Context, addr string) (Connection, error)

	OnDial func(fail bool)
	OnDrop func()
}

// dialCall is an in-flight dial shared by callers for the same address.
type dialCall struct {
	done chan struct{}
	conn Connection
	err  error
}

// NewConnCache builds a cache dialing with the given client mTLS config.
func NewConnCache(tlsCfg *tls.Config, enableQlog bool) *ConnCache {
	return &ConnCache{
		mu:      sync.Mutex{},
		conns:   make(map[string]Connection),
		pending: make(map[string]*dialCall),
		OnDial:  nil,
		OnDrop:  nil,
		dial: func(ctx context.Context, addr string) (Connection, error) {
			return DialQUIC(ctx, addr, tlsCfg, QuicConfig(enableQlog, false))
		},
	}
}

// Get returns the cached connection or dials a new one. Concurrent callers for
// the same address wait for one shared dial; if that dial died with the
// initiator's request, a live caller retries once on its own behalf.
func (c *ConnCache) Get(ctx context.Context, addr string) (Connection, error) {
	conn, err := c.getOnce(ctx, addr)
	if err != nil && errors.Is(err, context.Canceled) && ctx.Err() == nil {
		return c.getOnce(ctx, addr)
	}

	return conn, err
}

// Drop discards and closes the cached connection for addr so the next Get re-dials.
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

// CloseAll tears down every cached connection. Idempotent.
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

// reapClosed removes the map entry once the connection closes on its own.
// The identity check makes it a no-op for entries already removed via Drop/CloseAll.
func (c *ConnCache) reapClosed(addr string, conn Connection) {
	<-conn.Context().Done()

	c.mu.Lock()
	if c.conns[addr] == conn {
		delete(c.conns, addr)
	}
	c.mu.Unlock()
}

// getOnce is the single-flight core of Get.
func (c *ConnCache) getOnce(ctx context.Context, addr string) (Connection, error) {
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

	call := &dialCall{done: make(chan struct{})} //nolint:exhaustruct_v5 // conn and err are filled before done closes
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
