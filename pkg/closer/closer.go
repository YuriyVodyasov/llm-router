package closer

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"
)

type closeFn struct {
	fn      func(context.Context) error
	timeout time.Duration
	name    string
}

type Closer struct {
	mu   sync.Mutex
	once sync.Once
	fns  []closeFn
}

func New() *Closer {
	return &Closer{
		mu:   sync.Mutex{},
		once: sync.Once{},
		fns:  nil, // steps are registered opaquely; nil grows by appends like an uncapped make
	}
}

func (c *Closer) Register(name string, timeout time.Duration, fn func(context.Context) error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.fns = append(c.fns, closeFn{name: name, timeout: timeout, fn: fn})
}

func (c *Closer) CloseALL(ctx context.Context) error {
	var errs []error

	c.once.Do(func() {
		c.mu.Lock()
		defer c.mu.Unlock()

		if len(c.fns) == 0 {
			return
		}

		for _, fn := range slices.Backward(c.fns) {
			errs = append(errs, c.runOne(ctx, fn))
		}
	})

	return errors.Join(errs...)
}

// runOne executes a single close function under its own timeout budget so the
// cancel of one step cannot leak into the next (and no defer piles up in the
// caller's loop).
func (c *Closer) runOne(ctx context.Context, fn closeFn) error {
	cctx, cancel := context.WithTimeout(ctx, fn.timeout)
	defer cancel()

	err := fn.fn(cctx)
	if err != nil {
		return fmt.Errorf("failed to close %s: %w", fn.name, err)
	}

	return nil
}
