// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"sync"
	"time"

	"agentflow/internal/domain"
)

const (
	workflowSnapshotGatherWindow = time.Millisecond
	workflowSnapshotMaxBatches   = 128
	workflowSnapshotMaxWaiters   = 8
)

// workflowSnapshotReads shares an independent snapshot only with callers
// already waiting when the read starts. Its keys are the original lookup IDs.
type workflowSnapshotReads struct {
	mu      sync.Mutex
	pending map[string]*workflowSnapshotBatch
	active  int
}

type workflowSnapshotBatch struct {
	ctx     context.Context
	cancel  context.CancelFunc
	full    chan struct{}
	done    chan struct{}
	waiters int
	doc     workflowDoc
	err     error
}

func (r *workflowSnapshotReads) definition(ctx context.Context, id string, read func(context.Context, string) (workflowDoc, error)) (domain.WorkflowDefinition, error) {
	if err := ctx.Err(); err != nil {
		return domain.WorkflowDefinition{}, err
	}
	var batch *workflowSnapshotBatch
	if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) > workflowSnapshotGatherWindow {
		batch = r.join(id, read)
	}
	if batch == nil {
		doc, err := read(ctx, id)
		if err != nil {
			return domain.WorkflowDefinition{}, err
		}
		return doc.definition()
	}
	select {
	case <-ctx.Done():
		r.mu.Lock()
		batch.waiters--
		if batch.waiters == 0 {
			if r.pending[id] == batch {
				delete(r.pending, id)
			}
			batch.cancel()
		}
		r.mu.Unlock()
		return domain.WorkflowDefinition{}, ctx.Err()
	case <-batch.done:
		if err := ctx.Err(); err != nil {
			return domain.WorkflowDefinition{}, err
		}
		if batch.err != nil {
			return domain.WorkflowDefinition{}, batch.err
		}
		// Decode afresh so nested workflow data belongs to this caller.
		return batch.doc.definition()
	}
}

func (r *workflowSnapshotReads) join(id string, read func(context.Context, string) (workflowDoc, error)) *workflowSnapshotBatch {
	r.mu.Lock()
	defer r.mu.Unlock()
	batch := r.pending[id]
	if batch == nil {
		if r.active >= workflowSnapshotMaxBatches {
			return nil
		}
		if r.pending == nil {
			r.pending = make(map[string]*workflowSnapshotBatch)
		}
		ctx, cancel := context.WithCancel(context.Background())
		batch = &workflowSnapshotBatch{ctx: ctx, cancel: cancel, full: make(chan struct{}), done: make(chan struct{})}
		r.pending[id] = batch
		r.active++
		go r.run(id, batch, time.Now().Add(workflowSnapshotGatherWindow), read)
	}
	batch.waiters++
	if batch.waiters == workflowSnapshotMaxWaiters {
		delete(r.pending, id)
		close(batch.full)
	}
	return batch
}

func (r *workflowSnapshotReads) run(id string, batch *workflowSnapshotBatch, sealAt time.Time, read func(context.Context, string) (workflowDoc, error)) {
	timer := time.NewTimer(time.Until(sealAt))
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-batch.full:
	case <-batch.ctx.Done():
	}
	r.mu.Lock()
	if r.pending[id] == batch {
		delete(r.pending, id)
	}
	r.mu.Unlock()
	if batch.err = batch.ctx.Err(); batch.err == nil {
		batch.doc, batch.err = read(batch.ctx, id)
	}
	batch.cancel()
	r.mu.Lock()
	r.active--
	close(batch.done)
	r.mu.Unlock()
}
