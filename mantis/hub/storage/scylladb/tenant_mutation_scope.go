// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"crypto/rand"
	"errors"
)

// runtimeMutationPins keeps the read root alive even if an operator recovers
// the unpublished stage while its original writer is still in flight.
type runtimeMutationPins struct {
	read  TenantPin
	stage TenantPin
}

func (s *TenantStore) openRuntimeMutationSnapshot(ctx context.Context, tenant string) (Snapshot, TenantPin, error) {
	if _, native := s.db.(nativeTenantProtection); !native {
		view, err := s.OpenSnapshot(ctx, tenant)
		return view, TenantPin{}, err
	}
	readHint := s.db.readHead
	if backend, ok := s.db.(interface {
		readHeadHint(context.Context, string) (tenantHead, error)
	}); ok {
		readHint = backend.readHeadHint
	}
	view, err := s.readSnapshot(ctx, tenant, readHint)
	if err != nil {
		return Snapshot{}, TenantPin{}, err
	}
	for range runtimeCASAttempts {
		pins, err := s.acquireRuntimeMutationPins(ctx, view)
		if err != nil {
			return Snapshot{}, TenantPin{}, err
		}
		view.readScope = &snapshotReadScope{pin: pins.read}
		current, err := s.Read(ctx, tenant)
		if err == nil && sameTenantHeadPosition(view.head, current.head) {
			current.readScope = view.readScope
			return current, pins.stage, nil
		}
		// No command has used the speculative root or prepared a witness.
		view.finishRuntimeMutationSnapshot(ctx, pins.stage, false, &err)
		if err != nil {
			return Snapshot{}, TenantPin{}, err
		}
		// Pin the root just observed by the serial read and confirm it after
		// registration. The discarded root was never used to read business data.
		view = current
	}
	return Snapshot{}, TenantPin{}, ErrHeadChanged
}

func (s *TenantStore) acquireRuntimeMutationPins(ctx context.Context, view Snapshot) (runtimeMutationPins, error) {
	nonce := rand.Text()
	readID, stageID := "read_"+nonce, "stage_"+nonce
	register := func(state *tenantProtectionState) (runtimeMutationPins, bool, error) {
		out, err := existingRuntimeMutationPins(*state, view, readID, stageID)
		if err != nil || out.read.ID != "" || out.stage.ID != "" {
			return out, false, err
		}
		if state.Collection != nil {
			return out, false, ErrCollectionActive
		}
		if state.Pins == nil {
			state.Pins = make(map[string]TenantPin)
		}
		generation := state.Revision + 1
		if view.head.root != "" {
			out.read = TenantPin{Tenant: view.tenant, ID: readID, Kind: TenantPinSnapshot, Root: view.head.root, Generation: generation}
			state.Pins[out.read.ID] = out.read
		}
		// Frozen sources still serve idempotent replays from a read pin.
		if tenantWriteFreeze(*state).ID == "" {
			out.stage = TenantPin{Tenant: view.tenant, ID: stageID, Kind: tenantPinWitnessedStage, Generation: generation}
			state.Pins[out.stage.ID] = out.stage
		}
		return out, out.read.ID != "" || out.stage.ID != "", nil
	}
	pins, err := changeTenantProtection(ctx, s, view.tenant, register)
	if !errors.Is(err, ErrCommitUnknown) {
		return pins, err
	}
	if ctx.Err() == nil {
		// Reuse the same IDs so a late registration can only supply this pair.
		// No command has read the root or prepared a publication yet.
		retried, retryErr := changeTenantProtection(ctx, s, view.tenant, register)
		if retryErr == nil {
			return retried, nil
		}
		err = errors.Join(err, retryErr)
	}
	// Registration can time out after both pins are created. No command used
	// the root yet, so a serial observation can safely retire this admission.
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), leaseClockMargin)
	defer cancel()
	state, readErr := s.tenantProtection(cleanup, view.tenant)
	if readErr != nil {
		return runtimeMutationPins{}, errors.Join(err, readErr)
	}
	pins, readErr = existingRuntimeMutationPins(state, view, readID, stageID)
	if readErr != nil {
		return runtimeMutationPins{}, errors.Join(err, readErr)
	}
	view.readScope = &snapshotReadScope{pin: pins.read}
	view.finishRuntimeMutationSnapshot(cleanup, pins.stage, false, &err)
	return runtimeMutationPins{}, err
}

func existingRuntimeMutationPins(state tenantProtectionState, view Snapshot, readID, stageID string) (runtimeMutationPins, error) {
	pins := runtimeMutationPins{read: state.Pins[readID], stage: state.Pins[stageID]}
	if pins.read.ID != "" && (pins.read.Kind != TenantPinSnapshot || pins.read.Root != view.head.root) {
		return runtimeMutationPins{}, ErrTenantPinChanged
	}
	if pins.stage.ID != "" && (pins.stage.Kind != tenantPinWitnessedStage ||
		(view.head.root != "" && pins.read.Generation != pins.stage.Generation)) {
		return runtimeMutationPins{}, ErrTenantPinChanged
	}
	return pins, nil

}

func (s Snapshot) finishRuntimeMutationSnapshot(ctx context.Context, stage TenantPin, keepStage bool, resultErr *error) {
	if stage.ID == "" {
		s.finishSnapshotRead(ctx, resultErr)
		return
	}
	scope := s.readScope
	scope.mu.Lock()
	defer scope.mu.Unlock()
	scope.closed = true
	pins := []TenantPin{scope.pin}
	if !keepStage {
		pins = append(pins, stage)
	}
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), leaseClockMargin)
	defer cancel()
	_, err := changeTenantProtection(cleanup, s.store, s.tenant, func(state *tenantProtectionState) (struct{}, bool, error) {
		changed := false
		for _, pin := range pins {
			if pin.ID == "" {
				continue
			}
			current, exists := state.Pins[pin.ID]
			if !exists {
				continue
			}
			if current != pin {
				return struct{}{}, false, ErrTenantPinChanged
			}
			delete(state.Pins, pin.ID)
			delete(state.Publications, pin.ID)
			changed = true
		}
		return struct{}{}, changed, nil
	})
	if err != nil {
		*resultErr = errors.Join(*resultErr, err)
		return
	}
	scope.pin = TenantPin{}
}
