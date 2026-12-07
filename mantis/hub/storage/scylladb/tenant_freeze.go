// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"errors"

	"mantis.local/mantis/hub/storage"
)

var (
	ErrTenantWriteFrozen     = errors.New("ScyllaDB tenant writes are frozen")
	ErrTenantWriteFreezeLost = errors.New("ScyllaDB tenant write freeze was lost")
)

func tenantWriteFreeze(state tenantProtectionState) TenantPin {
	for _, pin := range state.Pins {
		if pin.blocksWrites() {
			return pin
		}
	}
	return TenantPin{}
}

// BeginTenantWriteFreeze excludes writes and collection without blocking readers.
// Repeating an active operation ID returns its original fence.
func (s *TenantStore) BeginTenantWriteFreeze(ctx context.Context, tenant, id string) (TenantPin, error) {
	var empty TenantPin
	if !storage.ValidRuntimeIdentifier(tenant) || !storage.ValidRuntimeIdentifier(id) {
		return empty, errors.New("ScyllaDB write freeze requires a tenant and operation identifier")
	}
	return changeTenantProtectionUsing(ctx, s, tenant, false, func(state *tenantProtectionState) (TenantPin, bool, error) {
		if state.SourceSeal != nil {
			return empty, false, ErrTenantSourceSealed
		}
		if current := tenantWriteFreeze(*state); current.ID != "" {
			if current.ID != id {
				return empty, false, ErrTenantWriteFrozen
			}
			return current, false, nil
		}
		if state.Collection != nil {
			return empty, false, ErrCollectionActive
		}
		for _, pin := range state.Pins {
			if pin.isStage() {
				return empty, false, ErrTenantWritesInFlight
			}
		}
		if _, used := state.Pins[id]; used {
			return empty, false, ErrTenantPinChanged
		}
		if state.Pins == nil {
			state.Pins = make(map[string]TenantPin)
		}
		freeze := TenantPin{Tenant: tenant, ID: id, Generation: state.Revision + 1, Kind: tenantPinWriteFreeze}
		state.Pins[id] = freeze
		return freeze, true, nil
	}, func(attempted, confirmed TenantPin) bool {
		// An operator can reuse an ID after thawing. Its new generation
		// cannot serve as the receipt for an earlier uncertain freeze.
		return attempted == confirmed
	})
}

func validTenantWriteFreeze(freeze TenantPin) bool {
	return freeze.Kind == tenantPinWriteFreeze && freeze.Root == "" && freeze.Generation > 0 &&
		storage.ValidRuntimeIdentifier(freeze.Tenant) && storage.ValidRuntimeIdentifier(freeze.ID)
}

// CurrentTenantWriteFreeze returns the active fence, including the sealed pin when cut over.
func (s *TenantStore) CurrentTenantWriteFreeze(ctx context.Context, tenant string) (*TenantPin, error) {
	state, err := s.tenantProtection(ctx, tenant)
	if err != nil {
		return nil, err
	}
	current := tenantWriteFreeze(state)
	if current.ID == "" {
		return nil, nil
	}
	return &current, nil
}

// EndTenantWriteFreezeByID is the operator form of generation-matched thaw.
func (s *TenantStore) EndTenantWriteFreezeByID(ctx context.Context, tenant, id string, generation int64) error {
	return s.EndTenantWriteFreeze(ctx, TenantPin{Tenant: tenant, ID: id, Generation: generation, Kind: tenantPinWriteFreeze})
}

// EndTenantWriteFreeze releases only that exact freeze generation.
func (s *TenantStore) EndTenantWriteFreeze(ctx context.Context, freeze TenantPin) error {
	if !validTenantWriteFreeze(freeze) {
		return ErrTenantWriteFreezeLost
	}
	_, err := changeTenantProtection(ctx, s, freeze.Tenant, func(state *tenantProtectionState) (struct{}, bool, error) {
		if state.SourceSeal != nil {
			return struct{}{}, false, ErrTenantSourceSealed
		}
		current := tenantWriteFreeze(*state)
		if current.ID == "" {
			return struct{}{}, false, nil
		}
		if current != freeze {
			return struct{}{}, false, ErrTenantWriteFreezeLost
		}
		delete(state.Pins, freeze.ID)
		return struct{}{}, true, nil
	})
	return err
}

func (s *TenantStore) checkTenantWriteFreeze(ctx context.Context, freeze TenantPin) error {
	state, err := s.tenantProtection(ctx, freeze.Tenant)
	if err != nil {
		return err
	}
	if state.Pins[freeze.ID] != freeze {
		return ErrTenantWriteFreezeLost
	}
	return nil
}

// ExportFrozenTenantArchive copies and verifies the authoritative root under
// the supplied freeze, leaving the freeze active for the caller.
func (s *TenantStore) ExportFrozenTenantArchive(ctx context.Context, freeze TenantPin) (_ TenantArchive, resultErr error) {
	var empty TenantArchive
	if !validTenantWriteFreeze(freeze) {
		return empty, ErrTenantWriteFreezeLost
	}
	if err := s.checkTenantWriteFreeze(ctx, freeze); err != nil {
		return empty, err
	}
	view, err := s.OpenSnapshot(ctx, freeze.Tenant)
	if err != nil {
		return empty, err
	}
	defer view.finishSnapshotRead(ctx, &resultErr)
	archive, err := view.ExportTenantArchive(ctx)
	if err != nil {
		return empty, err
	}
	if err := s.checkTenantWriteFreeze(ctx, freeze); err != nil {
		return empty, err
	}
	return archive, nil
}
