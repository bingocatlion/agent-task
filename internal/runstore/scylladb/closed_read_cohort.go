// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"sync"
	"time"
)

const (
	closedReadWindow        = time.Millisecond
	closedReadMaxCohorts    = 128
	closedReadMaxRecipients = 8
)

// closedReadCohort joins callers for one canonical read projection. Only
// callers admitted before the read starts receive its result. The returned
// value must be immutable or copied by each caller before mutation.
type closedReadCohort[K comparable, V any] struct {
	mu      sync.Mutex
	pending map[K]*closedReadBatch[V]
	active  int
	window  time.Duration
	// prepareContext may add instrumentation after the batch is sealed. It
	// must not inherit caller authority, deadlines or cancellation.
	prepareContext func(context.Context, []context.Context) context.Context
}

type closedReadBatch[V any] struct {
	ctx      context.Context
	cancel   context.CancelFunc
	ready    chan struct{}
	done     chan struct{}
	sealAt   time.Time
	admitted []context.Context
	waiting  int
	value    V
	err      error
}

func (c *closedReadCohort[K, V]) Do(ctx context.Context, key K, read func(context.Context, K) (V, error)) (V, error) {
	if err := ctx.Err(); err != nil {
		var zero V
		return zero, err
	}
	if deadline, ok := ctx.Deadline(); ok && time.Until(deadline) <= c.gatherWindow() {
		return read(ctx, key)
	}
	batch := c.join(ctx, key, read)
	if batch == nil {
		return read(ctx, key)
	}
	return c.await(ctx, key, batch)
}

func (c *closedReadCohort[K, V]) gatherWindow() time.Duration {
	if c.window != 0 {
		return c.window
	}
	return closedReadWindow
}

func (c *closedReadCohort[K, V]) join(ctx context.Context, key K, read func(context.Context, K) (V, error)) *closedReadBatch[V] {
	c.mu.Lock()
	defer c.mu.Unlock()
	batch := c.pending[key]
	if batch == nil {
		if c.active >= closedReadMaxCohorts {
			return nil
		}
		if c.pending == nil {
			c.pending = make(map[K]*closedReadBatch[V])
		}
		shared, cancel := context.WithCancel(context.Background())
		batch = &closedReadBatch[V]{ctx: shared, cancel: cancel, ready: make(chan struct{}, 1), done: make(chan struct{}),
			sealAt: time.Now().Add(c.gatherWindow()), admitted: make([]context.Context, 0, closedReadMaxRecipients)}
		c.pending[key] = batch
		c.active++
		go c.read(key, batch, read)
	}
	if len(batch.admitted) == closedReadMaxRecipients {
		return nil
	}
	batch.admitted = append(batch.admitted, ctx)
	batch.waiting++
	if len(batch.admitted) == closedReadMaxRecipients {
		batch.ready <- struct{}{}
	}
	return batch
}

func (c *closedReadCohort[K, V]) await(ctx context.Context, key K, batch *closedReadBatch[V]) (V, error) {
	select {
	case <-batch.done:
		if ctx.Err() == nil {
			return batch.value, batch.err
		}
	case <-ctx.Done():
		c.mu.Lock()
		batch.waiting--
		if batch.waiting == 0 {
			if c.pending[key] == batch {
				delete(c.pending, key)
			}
			batch.cancel()
		}
		c.mu.Unlock()
	}
	var zero V
	return zero, ctx.Err()
}

func (c *closedReadCohort[K, V]) read(key K, batch *closedReadBatch[V], read func(context.Context, K) (V, error)) {
	defer func() {
		batch.cancel()
		c.mu.Lock()
		c.active--
		close(batch.done)
		c.mu.Unlock()
	}()
	timer := time.NewTimer(time.Until(batch.sealAt))
	select {
	case <-timer.C:
	case <-batch.ready:
	case <-batch.ctx.Done():
	}
	timer.Stop()
	c.mu.Lock()
	if c.pending[key] == batch {
		delete(c.pending, key)
	}
	c.mu.Unlock()
	for _, waiter := range batch.admitted {
		if waiter.Err() == nil && batch.ctx.Err() == nil {
			ctx, cancel := context.WithTimeout(batch.ctx, commandTimeout)
			defer cancel()
			if c.prepareContext != nil {
				ctx = c.prepareContext(ctx, batch.admitted)
			}
			batch.value, batch.err = read(ctx, key)
			return
		}
	}
	batch.err = context.Canceled
}
