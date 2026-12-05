// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"crypto/rand"

	"mantis.local/mantis/hub/storage"
)

// runtimeExpiryBatch identifies the first event of one publication attempt.
type runtimeExpiryBatch struct {
	firstEvent string
	nonce      string
	count      int
}

// runRuntimeExpiryBatch reconciles only the batch planned by this invocation.
func runRuntimeExpiryBatch(ctx context.Context, s *TenantStore, tenant string,
	plan func(*runtimeMutation, *runtimeExpiryBatch) (int, error),
) (int, error) {
	var batch runtimeExpiryBatch
	return runRuntimeReconciledCommand(ctx, s, tenant, true, func(tx *runtimeMutation, replayOnly bool) (int, error) {
		if replayOnly {
			return batch.confirm(ctx, tx.snapshot)
		}
		batch = runtimeExpiryBatch{}
		count, err := plan(tx, &batch)
		batch.count = count
		return count, err
	})
}

// confirm reads an immutable event from the current published root.
func (b runtimeExpiryBatch) confirm(ctx context.Context, view Snapshot) (int, error) {
	if b.firstEvent == "" || b.count == 0 {
		return 0, ErrCommitUnknown
	}
	event, found, err := record[storedRuntimeEvent](ctx, view, b.firstEvent)
	if err != nil {
		return 0, err
	}
	if !found || event.ExpiryBatch != b.nonce {
		return 0, ErrCommitUnknown
	}
	return b.count, nil
}

// event adds a witness to the first expiry event. A claim's inline expiry uses its own receipt.
func (b *runtimeExpiryBatch) event(tx *runtimeMutation, project *runtimeProject, event storage.RuntimeProjectEvent) error {
	if b == nil || b.firstEvent != "" {
		return tx.event(project, event)
	}
	b.nonce = rand.Text()
	if err := tx.appendEvent(project, storedRuntimeEvent{RuntimeProjectEvent: event, ExpiryBatch: b.nonce}); err != nil {
		return err
	}
	b.firstEvent = eventKey(project.ID, project.Cursor)
	return nil
}
