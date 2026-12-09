// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"errors"
	"maps"
	"math"
	"slices"
	"time"

	"mantis.local/mantis/hub/storage"
)

var ErrPublicationNotPrepared = errors.New("ScyllaDB tenant publication has no durable witness")

// TenantCommitPosition identifies one serial observation of a tenant head.
type TenantCommitPosition struct {
	Revision, StorageEpoch int64
	Root                   string
	CommittedAt            time.Time
	Packed                 bool `json:",omitempty"`
}

func (p TenantCommitPosition) head() tenantHead {
	return tenantHead{revision: p.Revision, epoch: p.StorageEpoch, root: p.Root, committedAt: p.CommittedAt, packed: p.Packed}
}

func commitPosition(head tenantHead) TenantCommitPosition {
	return TenantCommitPosition{Revision: head.revision, StorageEpoch: head.epoch, Root: head.root, CommittedAt: head.committedAt.UTC(), Packed: head.packed}
}

// TenantPublication records the exact head CAS after all node staging has finished.
type TenantPublication struct {
	Pin           TenantPin
	Before, After TenantCommitPosition
}

// TenantPublicationRecovery records the proof for retiring one publication pin.
// Superseded means the old CAS can no longer apply. Domain receipts establish its historical effect.
type TenantPublicationRecovery struct {
	Pin     TenantPin
	Head    TenantCommitPosition
	Outcome string
}

const (
	publicationPublished  = "published"
	publicationFenced     = "fenced"
	publicationSuperseded = "superseded"
	publicationAborted    = "aborted-before-publication"
)

func validTenantHead(head tenantHead) bool {
	return head == (tenantHead{}) ||
		(head.revision >= 0 && head.epoch > 0 && !head.committedAt.IsZero() &&
			(head.root == "" || (head.revision > 0 && validNodeRef(head.root))))
}

func validPublicationPin(pin TenantPin) bool {
	return pin.isStage() && pin.Root == "" && pin.Generation > 0 &&
		storage.ValidRuntimeIdentifier(pin.Tenant) && storage.ValidRuntimeIdentifier(pin.ID)
}

func validatePublicationJournal(state tenantProtectionState, tenant string) error {
	for id, witness := range state.Publications {
		before, after := witness.Before.head(), witness.After.head()
		pin, exists := state.Pins[id]
		if !exists || !validPublicationPin(pin) || witness.Pin != pin ||
			!validTenantHead(before) || !validTenantHead(after) || before.epoch == math.MaxInt64 ||
			(before.packed && !after.packed) ||
			after.revision <= before.revision || after.epoch < before.epoch || after.committedAt.Before(before.committedAt) {
			return ErrNodeIntegrity
		}
	}
	for generation, receipt := range state.PublicationRecoveries {
		if !validPublicationPin(receipt.Pin) || receipt.Pin.Tenant != tenant || receipt.Pin.Generation != generation ||
			generation >= state.Revision || state.Pins[receipt.Pin.ID] == receipt.Pin {
			return ErrNodeIntegrity
		}
		if receipt.Outcome == publicationAborted {
			if receipt.Pin.Kind != tenantPinWitnessedStage || receipt.Head != (TenantCommitPosition{}) {
				return ErrNodeIntegrity
			}
			continue
		}
		if !validTenantHead(receipt.Head.head()) || receipt.Head.StorageEpoch == 0 {
			return ErrNodeIntegrity
		}
		switch receipt.Outcome {
		case publicationPublished:
			if receipt.Head.Revision == 0 {
				return ErrNodeIntegrity
			}
		case publicationFenced, publicationSuperseded:
		default:
			return ErrNodeIntegrity
		}
	}
	return nil
}

func (s *TenantStore) prepareTenantPublication(ctx context.Context, pin TenantPin, before, after tenantHead) error {
	if pin.ID == "" {
		return nil
	}
	witness := TenantPublication{Pin: pin, Before: commitPosition(before), After: commitPosition(after)}
	observation, _ := ctx.Value(competingPublicationKey{}).(*bool)
	competing, err := changeRuntimeMutationProtection(ctx, s, pin.Tenant, func(state *tenantProtectionState) (bool, bool, error) {
		if state.Pins[pin.ID] != pin {
			return false, false, ErrTenantPinChanged
		}
		peer := false
		if observation != nil {
			for id, other := range state.Pins {
				if id != pin.ID && other.isStage() {
					peer = true
					break
				}
			}
		}
		if previous, exists := state.Publications[pin.ID]; exists {
			if previous != witness {
				return false, false, ErrNodeIntegrity
			}
			return peer, false, nil
		}
		if state.Publications == nil {
			state.Publications = make(map[string]TenantPublication)
		}
		state.Publications[pin.ID] = witness
		return peer, true, nil
	})
	if err == nil && observation != nil {
		*observation = competing
	}
	if errors.Is(err, ErrCommitUnknown) {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), leaseClockMargin)
		defer cancel()
		cleared, cleanupErr := s.releaseUnpreparedTenantStage(cleanup, pin)
		if cleared {
			return errors.Join(ErrPublicationNotPrepared, err, cleanupErr)
		}
		return errors.Join(err, cleanupErr)
	}
	return err
}

func (s *TenantStore) releaseUnpreparedTenantStage(ctx context.Context, pin TenantPin) (bool, error) {
	return changeTenantProtection(ctx, s, pin.Tenant, func(state *tenantProtectionState) (bool, bool, error) {
		current, active := state.Pins[pin.ID]
		if !active {
			return true, false, nil
		}
		if current != pin {
			return false, false, ErrTenantPinChanged
		}
		// Once visible to another instance, the witness may cause a head CAS.
		// Keep its stage until that possibility has been resolved.
		if _, prepared := state.Publications[pin.ID]; prepared {
			return false, false, nil
		}
		delete(state.Pins, pin.ID)
		return true, true, nil
	})
}

// ListTenantPublications returns recoverable witnesses for exactly one tenant.
func (s *TenantStore) ListTenantPublications(ctx context.Context, tenant string) ([]TenantPublication, error) {
	state, err := s.tenantProtection(ctx, tenant)
	if err != nil {
		return nil, err
	}
	ids := slices.Sorted(maps.Keys(state.Publications))
	witnesses := make([]TenantPublication, 0, len(ids))
	for _, id := range ids {
		witnesses = append(witnesses, state.Publications[id])
	}
	return witnesses, nil
}

// TenantPublicationStage describes a staging pin and whether it can be recovered.
type TenantPublicationStage struct {
	Pin         TenantPin          `json:"pin"`
	State       string             `json:"state"`
	Publication *TenantPublication `json:"publication,omitempty"`
}

// ListTenantPublicationStages inspects all active write pins for one tenant.
func (s *TenantStore) ListTenantPublicationStages(ctx context.Context, tenant string) ([]TenantPublicationStage, error) {
	state, err := s.tenantProtection(ctx, tenant)
	if err != nil {
		return nil, err
	}
	stages := make([]TenantPublicationStage, 0)
	for _, id := range slices.Sorted(maps.Keys(state.Pins)) {
		pin := state.Pins[id]
		if !pin.isStage() {
			continue
		}
		stage := TenantPublicationStage{Pin: pin, State: "legacy-unprepared"}
		if publication, prepared := state.Publications[id]; prepared {
			stage.State = "prepared"
			stage.Publication = &publication
		} else if pin.Kind == tenantPinWitnessedStage {
			stage.State = "staging"
		}
		stages = append(stages, stage)
	}
	return stages, nil
}

func (s *TenantStore) tenantProtection(ctx context.Context, tenant string) (tenantProtectionState, error) {
	if !storage.ValidRuntimeIdentifier(tenant) {
		return tenantProtectionState{}, ErrTenantPinChanged
	}
	db, ok := s.db.(tenantProtectionBackend)
	if !ok {
		return tenantProtectionState{}, errors.New("ScyllaDB durable tenant protection is unavailable")
	}
	return readTenantProtection(ctx, db, tenant)
}

// RecoverTenantPublication retires the exact stage only after its publish CAS
// is proven, fenced, or atomically ruled out by removing the stage before preparation.
func (s *TenantStore) RecoverTenantPublication(ctx context.Context, pin TenantPin) (TenantPublicationRecovery, error) {
	var empty TenantPublicationRecovery
	if !validPublicationPin(pin) {
		return empty, ErrTenantPinChanged
	}
	state, err := s.tenantProtection(ctx, pin.Tenant)
	if err != nil {
		return empty, err
	}
	return s.recoverPublication(ctx, state, pin)
}

// RecoverTenantPublicationByID recovers the exact tenant, pin ID and generation,
// including replay of completed recoveries that no longer appear in the stage list.
func (s *TenantStore) RecoverTenantPublicationByID(ctx context.Context, tenant, id string, generation int64) (TenantPublicationRecovery, error) {
	var empty TenantPublicationRecovery
	if !storage.ValidRuntimeIdentifier(id) || generation < 1 {
		return empty, ErrTenantPinChanged
	}
	state, err := s.tenantProtection(ctx, tenant)
	if err != nil {
		return empty, err
	}
	if receipt, exists := state.PublicationRecoveries[generation]; exists && receipt.Pin.ID == id {
		return receipt, nil
	}
	pin := state.Pins[id]
	if !pin.isStage() || pin.Generation != generation {
		return empty, ErrTenantPinChanged
	}
	return s.recoverPublication(ctx, state, pin)
}

func (s *TenantStore) recoverPublication(ctx context.Context, state tenantProtectionState, pin TenantPin) (TenantPublicationRecovery, error) {
	var empty TenantPublicationRecovery
	if receipt, exists := state.PublicationRecoveries[pin.Generation]; exists && receipt.Pin == pin {
		return receipt, nil
	}
	if state.Pins[pin.ID] != pin {
		return empty, ErrTenantPinChanged
	}
	witness, prepared := state.Publications[pin.ID]
	if !prepared {
		if pin.Kind != tenantPinWitnessedStage {
			return empty, ErrPublicationNotPrepared
		}
		return s.finishPublicationRecovery(ctx, TenantPublicationRecovery{Pin: pin, Outcome: publicationAborted})
	}
	receipt, err := s.proveTenantPublication(ctx, witness)
	if err != nil {
		return empty, err
	}
	return s.finishPublicationRecovery(ctx, receipt)
}

func (s *TenantStore) finishPublicationRecovery(ctx context.Context, receipt TenantPublicationRecovery) (TenantPublicationRecovery, error) {
	var empty TenantPublicationRecovery
	pin := receipt.Pin
	return changeTenantProtection(ctx, s, pin.Tenant, func(state *tenantProtectionState) (TenantPublicationRecovery, bool, error) {
		if existing, exists := state.PublicationRecoveries[pin.Generation]; exists {
			if existing.Pin != pin {
				return empty, false, ErrTenantPinChanged
			}
			return existing, false, nil
		}
		current, active := state.Pins[pin.ID]
		if (active || receipt.Outcome == publicationAborted) && current != pin {
			return empty, false, ErrTenantPinChanged
		}
		if receipt.Outcome == publicationAborted {
			// Preparation and retirement contend on the same protection row.
			// If preparation won, recovery must prove the head CAS instead.
			if _, prepared := state.Publications[pin.ID]; prepared {
				return empty, false, ErrHeadChanged
			}
		}
		delete(state.Pins, pin.ID)
		delete(state.Publications, pin.ID)
		if state.PublicationRecoveries == nil {
			state.PublicationRecoveries = make(map[int64]TenantPublicationRecovery)
		}
		state.PublicationRecoveries[pin.Generation] = receipt
		return receipt, true, nil
	})
}

func (s *TenantStore) proveTenantPublication(ctx context.Context, witness TenantPublication) (TenantPublicationRecovery, error) {
	tenant := witness.Pin.Tenant
	before, after := witness.Before.head(), witness.After.head()
	fence := before
	fence.epoch++
	if fence.committedAt.IsZero() {
		fence.committedAt = after.committedAt
	}
	current, err := s.Read(ctx, tenant)
	if err != nil {
		return TenantPublicationRecovery{}, err
	}
	if sameTenantHeadPosition(current.head, before) {
		if !current.head.committedAt.Equal(before.committedAt) {
			return TenantPublicationRecovery{}, ErrNodeIntegrity
		}
		applied, commitErr := s.db.compareHead(ctx, tenant, before, fence)
		if applied && commitErr == nil {
			return TenantPublicationRecovery{Pin: witness.Pin, Head: commitPosition(fence), Outcome: publicationFenced}, nil
		}
		current, err = s.Read(ctx, tenant)
		if err != nil || sameTenantHeadPosition(current.head, before) {
			return TenantPublicationRecovery{}, errors.Join(ErrCommitUnknown, commitErr, err)
		}
	}
	head := current.head
	receipt := TenantPublicationRecovery{Pin: witness.Pin, Head: commitPosition(head)}
	switch {
	case sameTenantHeadPosition(head, after) && head.committedAt.Equal(after.committedAt):
		receipt.Outcome = publicationPublished
	case sameTenantHeadPosition(head, fence):
		receipt.Outcome = publicationFenced
	case head.revision > before.revision || (head.revision == before.revision && head.epoch > before.epoch):
		receipt.Outcome = publicationSuperseded
	default:
		return TenantPublicationRecovery{}, ErrNodeIntegrity
	}
	return receipt, nil
}
