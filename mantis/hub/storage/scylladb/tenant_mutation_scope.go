// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"crypto/rand"
	"errors"
	"strings"
	"time"
)

// runtimeMutationPins keeps the read root alive even if an operator recovers
// the unpublished stage while its original writer is still in flight.
type runtimeMutationPins struct {
	read           TenantPin
	stage          TenantPin
	precedingStage TenantPin
}

func (s *TenantStore) openRuntimeMutationSnapshot(ctx context.Context, tenant string, replacing *runtimeMutationPins) (_ Snapshot, _ TenantPin, resultErr error) {
	if _, native := s.db.(nativeTenantProtection); !native {
		view, err := s.OpenSnapshot(ctx, tenant)
		return view, TenantPin{}, err
	}
	if replacing == nil {
		replacing = new(runtimeMutationPins)
	}
	defer func() {
		if resultErr != nil {
			s.finishRetainedMutationPins(ctx, tenant, replacing, &resultErr)
		}
	}()
	readHint := s.db.readHead
	if backend, ok := s.db.(tenantHeadHintReader); ok && *replacing == (runtimeMutationPins{}) {
		readHint = backend.readHeadHint
	}
	setTaskCreationPinPart(ctx, taskCreationPinInitialRead)
	view, err := s.readSnapshot(ctx, tenant, readHint)
	if err != nil {
		return Snapshot{}, TenantPin{}, err
	}
	for range runtimeCASAttempts {
		setTaskCreationPinPart(ctx, taskCreationPinRegister)
		pins, err := s.acquireRuntimeMutationPins(ctx, view, *replacing)
		if err != nil {
			return Snapshot{}, TenantPin{}, err
		}
		*replacing = pins
		setTaskCreationPinPart(ctx, taskCreationPinConfirm)
		current, err := s.Read(ctx, tenant)
		if err != nil {
			return Snapshot{}, TenantPin{}, err
		}
		if sameTenantHeadPosition(view.head, current.head) {
			current.readScope = &snapshotReadScope{pin: pins.read}
			current.precedingStage = pins.precedingStage
			*replacing = runtimeMutationPins{}
			return current, pins.stage, nil
		}
		// Replace the unused pair while pinning the head just observed. Confirm
		// that head again before reading any business data.
		view = current
	}
	return Snapshot{}, TenantPin{}, ErrHeadChanged
}

func (s *TenantStore) acquireRuntimeMutationPins(ctx context.Context, view Snapshot, replacing runtimeMutationPins) (runtimeMutationPins, error) {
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
		if witness, exists := state.Publications[replacing.stage.ID]; exists &&
			view.head.revision <= witness.Before.Revision && view.head.epoch <= witness.Before.StorageEpoch {
			// The new serial observation must fence a witnessed comparison
			// before its stage can be retired in the same protection update.
			return out, false, ErrHeadChanged
		}
		retired, err := retireRuntimeMutationPins(state, replacing.read, replacing.stage)
		if err != nil {
			return out, false, err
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
			if ctx.Value(competingPublicationKey{}) != nil {
				out.precedingStage = earliestStageOnRoot(*state, view.head)
			}
			state.Pins[out.stage.ID] = out.stage
		}
		return out, retired || out.read.ID != "" || out.stage.ID != "", nil
	}
	pins, err := changeRuntimeMutationProtection(ctx, s, view.tenant, register)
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

func earliestStageOnRoot(state tenantProtectionState, head tenantHead) TenantPin {
	if head.root == "" {
		return TenantPin{}
	}
	var first TenantPin
	for _, stage := range state.Pins {
		if stage.Kind != tenantPinWitnessedStage {
			continue
		}
		nonce, ok := strings.CutPrefix(stage.ID, "stage_")
		if !ok {
			continue
		}
		read := state.Pins["read_"+nonce]
		if read.Kind != TenantPinSnapshot || read.Root != head.root || read.Generation != stage.Generation {
			continue
		}
		if witness, found := state.Publications[stage.ID]; found && !sameTenantHeadPosition(witness.Before.head(), head) {
			continue
		}
		if first.ID == "" || stage.Generation < first.Generation {
			first = stage
		}
	}
	return first
}

const (
	taskStageAdmissionLimit = 42 * time.Millisecond
	taskStageAdmissionPoll  = 7 * time.Millisecond
)

// Await a prior stage on the same head without holding a local protection lock.
// A stalled pin can delay admission only until the wait limit. The regular
// head CAS still determines whether this cohort can publish.
func (s Snapshot) awaitPriorTaskStage(ctx context.Context) error {
	if s.precedingStage.ID == "" {
		return nil
	}
	hint, canReadHead := s.store.db.(tenantHeadHintReader)
	protection, canReadProtection := s.store.db.(tenantProtectionHintReader)
	if !canReadHead || !canReadProtection {
		return nil
	}
	setTaskCreationPinPart(ctx, taskCreationPinWait)
	wait, cancel := context.WithTimeout(ctx, taskStageAdmissionLimit)
	defer cancel()
	poll := time.NewTicker(taskStageAdmissionPoll)
	defer poll.Stop()
	for {
		select {
		case <-wait.Done():
			return ctx.Err()
		case <-poll.C:
			if errors.Is(s.checkStagingHead(wait, hint), ErrHeadChanged) {
				return ErrHeadChanged
			}
			state, err := protection.readProtectionHint(wait, s.tenant)
			if err == nil && state.Pins[s.precedingStage.ID] != s.precedingStage {
				return nil
			}
		}
	}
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

// finishRetainedMutationPins retires an unused pair after a failed exchange or
// the last known retry. It uses the same generation checks as normal cleanup.
func (s *TenantStore) finishRetainedMutationPins(ctx context.Context, tenant string, retained *runtimeMutationPins, resultErr *error) {
	if *retained == (runtimeMutationPins{}) {
		return
	}
	view := Snapshot{store: s, tenant: tenant, readScope: &snapshotReadScope{pin: retained.read}}
	view.finishRuntimeMutationSnapshot(ctx, retained.stage, false, resultErr)
	*retained = runtimeMutationPins{}
}

func retireRuntimeMutationPins(state *tenantProtectionState, pins ...TenantPin) (changed bool, err error) {
	for _, pin := range pins {
		if pin.ID == "" {
			continue
		}
		current, exists := state.Pins[pin.ID]
		if !exists {
			continue
		}
		if current != pin {
			return false, ErrTenantPinChanged
		}
		delete(state.Pins, pin.ID)
		delete(state.Publications, pin.ID)
		changed = true
	}
	return changed, nil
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
	_, err := changeRuntimeMutationProtection(cleanup, s.store, s.tenant, func(state *tenantProtectionState) (struct{}, bool, error) {
		changed, err := retireRuntimeMutationPins(state, pins...)
		return struct{}{}, changed, err
	})
	if err != nil {
		*resultErr = errors.Join(*resultErr, err)
		return
	}
	scope.pin = TenantPin{}
}
