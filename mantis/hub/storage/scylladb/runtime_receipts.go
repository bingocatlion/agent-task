// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"errors"

	"mantis.local/mantis/hub/storage"
)

// The command's original coordinate also locates receipts written by older Hubs.
// During reconciliation, a missing receipt stops the plan before it can apply.
type runtimeKeyedReceipts[K any] struct {
	tx         *runtimeMutation
	coordinate func(K) string
	replayOnly bool
}

func (r runtimeKeyedReceipts[K]) Find(ctx context.Context, key K) (storage.Receipt, bool, error) {
	prior, found, err := record[storage.Receipt](ctx, r.tx.snapshot, r.coordinate(key))
	if r.replayOnly && !found && err == nil {
		err = ErrCommitUnknown
	}
	return prior, found, err
}

func (r runtimeKeyedReceipts[K]) Save(_ context.Context, key K, receipt storage.Receipt) error {
	if r.replayOnly {
		return ErrCommitUnknown
	}
	return r.tx.put(r.coordinate(key), receipt)
}

func runRuntimeReceiptCommand[T any](ctx context.Context, s *TenantStore, tenant, request string,
	plan func(*runtimeMutation, storage.ReceiptWriter) (T, error),
) (T, error) {
	return runRuntimeKeyedCommand(ctx, s, tenant, request, claimReceiptKey, func(tx *runtimeMutation, receipts runtimeKeyedReceipts[storage.CommandKey]) (T, error) {
		return plan(tx, receipts)
	})
}

// runRuntimeKeyedCommand shares authorization and response decoding between a
// normal keyed write and reconciliation against a fresh pinned snapshot.
func runRuntimeKeyedCommand[T, K any](ctx context.Context, s *TenantStore, tenant, request string, coordinate func(K) string,
	plan func(*runtimeMutation, runtimeKeyedReceipts[K]) (T, error),
) (T, error) {
	keyedPlan := func(tx *runtimeMutation, replayOnly bool) (T, error) {
		return plan(tx, runtimeKeyedReceipts[K]{tx: tx, coordinate: coordinate, replayOnly: replayOnly})
	}
	if request != "" && ctx.Err() == nil {
		if queueKey, native := runtimeMutationQueueKey(s, tenant); native && nativeMutationQueue.occupied(queueKey) {
			// A published receipt can be read without waiting for a queued mutation.
			replayed, err := readRuntimeReceiptSnapshot(ctx, s, tenant, keyedPlan)
			if err == nil {
				return replayed, nil
			}
			var fault *storage.TaskClaimError
			if errors.As(err, &fault) {
				var empty T
				return empty, err
			}
		}
	}
	return runRuntimeReconciledCommand(ctx, s, tenant, request != "", keyedPlan)
}

// In replay mode the plan must use only previously published state and must
// return ErrCommitUnknown if it cannot prove the original outcome.
func runRuntimeReconciledCommand[T any](ctx context.Context, s *TenantStore, tenant string, reconcile bool,
	plan func(*runtimeMutation, bool) (T, error),
) (T, error) {
	out, err := runRuntimeMutation(ctx, s, tenant, func(tx *runtimeMutation) (T, error) {
		return plan(tx, false)
	})
	if !reconcile || !errors.Is(err, ErrCommitUnknown) || ctx.Err() != nil {
		return out, err
	}
	replay, readErr := readRuntimeReceiptSnapshot(ctx, s, tenant, plan)
	if readErr == nil {
		return replay, nil
	}
	var empty T
	var fault *storage.TaskClaimError
	if errors.As(readErr, &fault) {
		return empty, readErr
	}
	return empty, err
}

func readRuntimeReceiptSnapshot[T any](ctx context.Context, s *TenantStore, tenant string,
	plan func(*runtimeMutation, bool) (T, error),
) (T, error) {
	view, readErr := s.OpenSnapshot(ctx, tenant)
	if readErr != nil {
		var empty T
		return empty, readErr
	}
	tx := &runtimeMutation{snapshot: view}
	replay, readErr := plan(tx, true)
	view.finishSnapshotRead(ctx, &readErr)
	return replay, readErr
}
