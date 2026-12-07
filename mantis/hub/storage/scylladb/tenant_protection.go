// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"math"
	retryrand "math/rand/v2"
	"slices"
	"time"

	"mantis.local/mantis/hub/storage"
)

var (
	ErrCollectionActive     = errors.New("ScyllaDB tenant collection is active")
	ErrCollectionFenceLost  = errors.New("ScyllaDB tenant collection fence was lost")
	ErrTenantWritesInFlight = errors.New("ScyllaDB tenant writes are still in flight")
	ErrTenantPinChanged     = errors.New("ScyllaDB tenant pin no longer matches that operation")
)

type TenantPinKind string

const (
	TenantPinSnapshot       TenantPinKind = "snapshot"
	TenantPinBackup         TenantPinKind = "backup"
	tenantPinStage          TenantPinKind = "stage"
	tenantPinWitnessedStage TenantPinKind = "stage-with-witness"
	tenantPinWriteFreeze    TenantPinKind = "write-freeze"
	// The distinct kind also makes pre-cutover binaries reject sealed state.
	tenantPinCutoverSeal TenantPinKind = "cutover-sealed"
)

// TenantPin identifies a protected root or an in-flight staged write.
type TenantPin struct {
	Tenant, ID, Root string
	Generation       int64
	Kind             TenantPinKind
}

func (p TenantPin) isStage() bool {
	return p.Kind == tenantPinStage || p.Kind == tenantPinWitnessedStage
}

// blocksWrites reports whether an ordinary pin release must leave this fence intact.
func (p TenantPin) blocksWrites() bool {
	return p.Kind == tenantPinWriteFreeze || p.Kind == tenantPinCutoverSeal
}

// TenantCollectionFence identifies one maintenance generation across all Hub instances.
type TenantCollectionFence struct {
	Tenant, ID   string
	Generation   int64
	Before       time.Time
	Roots        []string
	GraphProject string `json:"GraphProject,omitempty"`
	GraphLimit   int    `json:"GraphLimit,omitempty"`
	Knowledge    bool   `json:"Knowledge,omitempty"`
}

type tenantProtectionState struct {
	Revision              int64
	SourceSeal            *storage.ScyllaCutoverSeal `json:"SourceSeal,omitempty"`
	Pins                  map[string]TenantPin
	Collection            *TenantCollectionFence
	Deletion              *tenantCollectionBatch
	CollectionReceipts    map[string]TenantCollectionReceipt
	Publications          map[string]TenantPublication
	PublicationRecoveries map[int64]TenantPublicationRecovery
}

type tenantProtectionBackend interface {
	readProtection(context.Context, string) (tenantProtectionState, error)
	compareProtection(context.Context, string, int64, tenantProtectionState) (bool, error)
}

type nativeTenantProtection interface {
	tenantProtectionBackend
	protectionGroup() string
}

type tenantProtectionHintReader interface {
	readProtectionHint(context.Context, string) (tenantProtectionState, error)
}

func readTenantProtection(ctx context.Context, db tenantProtectionBackend, tenant string) (tenantProtectionState, error) {
	return readTenantProtectionAt(ctx, tenant, db.readProtection)
}

func readTenantProtectionAt(ctx context.Context, tenant string, read func(context.Context, string) (tenantProtectionState, error)) (tenantProtectionState, error) {
	state, err := read(ctx, tenant)
	if err != nil {
		return tenantProtectionState{}, err
	}
	if state.Revision < 0 {
		return tenantProtectionState{}, ErrNodeIntegrity
	}
	var hasStage, hasFreeze, hasSeal bool
	for id, pin := range state.Pins {
		if pin.ID != id || pin.Tenant != tenant || !storage.ValidRuntimeIdentifier(id) ||
			pin.Generation < 1 || pin.Generation > state.Revision ||
			(pin.Root != "" && !validNodeRef(pin.Root)) {
			return tenantProtectionState{}, ErrNodeIntegrity
		}
		switch pin.Kind {
		case TenantPinSnapshot, TenantPinBackup:
		case tenantPinStage, tenantPinWitnessedStage:
			if pin.Root != "" || state.Collection != nil {
				return tenantProtectionState{}, ErrNodeIntegrity
			}
			hasStage = true
		case tenantPinWriteFreeze:
			if hasFreeze || pin.Root != "" || state.Collection != nil {
				return tenantProtectionState{}, ErrNodeIntegrity
			}
			hasFreeze = true
		case tenantPinCutoverSeal:
			if hasFreeze || state.Collection != nil || !validTenantCutoverSeal(state.SourceSeal, pin) {
				return tenantProtectionState{}, ErrNodeIntegrity
			}
			hasFreeze, hasSeal = true, true
		default:
			return tenantProtectionState{}, ErrNodeIntegrity
		}
	}
	if (hasStage && hasFreeze) || hasSeal != (state.SourceSeal != nil) {
		return tenantProtectionState{}, ErrNodeIntegrity
	}
	if fence := state.Collection; fence != nil {
		if fence.Tenant != tenant || !storage.ValidRuntimeIdentifier(fence.ID) || fence.Generation < 1 ||
			fence.Generation > state.Revision || fence.Before.IsZero() {
			return tenantProtectionState{}, ErrNodeIntegrity
		}
		if (fence.GraphProject == "" && (fence.GraphLimit != 0 || fence.Knowledge)) || (fence.GraphProject != "" &&
			(!storage.ValidRuntimeIdentifier(fence.GraphProject) || fence.GraphLimit < 1 || fence.GraphLimit > graphCollectionLimit(fence.Knowledge))) {
			return tenantProtectionState{}, ErrNodeIntegrity
		}
		for i, root := range fence.Roots {
			if !validNodeRef(root) || (i > 0 && root <= fence.Roots[i-1]) {
				return tenantProtectionState{}, ErrNodeIntegrity
			}
		}
		for _, pin := range state.Pins {
			_, captured := slices.BinarySearch(fence.Roots, pin.Root)
			if pin.Generation >= fence.Generation || (pin.Root != "" && !captured) {
				return tenantProtectionState{}, ErrNodeIntegrity
			}
		}
	}
	if err := validateCollectionJournal(state); err != nil {
		return tenantProtectionState{}, err
	}
	if err := validatePublicationJournal(state, tenant); err != nil {
		return tenantProtectionState{}, err
	}
	return state, nil
}

func changeTenantProtection[T any](ctx context.Context, s *TenantStore, tenant string, edit func(*tenantProtectionState) (T, bool, error)) (T, error) {
	return changeTenantProtectionUsing(ctx, s, tenant, false, edit, nil)
}

func changeRuntimeMutationProtection[T any](ctx context.Context, s *TenantStore, tenant string, edit func(*tenantProtectionState) (T, bool, error)) (T, error) {
	return changeTenantProtectionUsing(ctx, s, tenant, true, edit, nil)
}

func changeTenantProtectionUsing[T any](ctx context.Context, s *TenantStore, tenant string, allowHint bool,
	edit func(*tenantProtectionState) (T, bool, error), matchesAttempt func(T, T) bool,
) (T, error) {
	var empty T
	db, ok := s.db.(tenantProtectionBackend)
	if !ok {
		return empty, errors.New("ScyllaDB durable tenant protection is unavailable")
	}
	attempts := runtimeCASAttempts
	native, shared := db.(nativeTenantProtection)
	if shared {
		// Queue only the local read/CAS loop. Other processes are still fenced by CQL.
		leave, err := nativeProtectionQueue.enter(ctx, native.protectionGroup()+"\x00"+tenant)
		if err != nil {
			return empty, err
		}
		defer leave()
		attempts = 12
	}
	hint, canHint := db.(tenantProtectionHintReader)
	useHint := allowHint && canHint
	for attempt := 0; attempt < attempts; {
		read, hinted := db.readProtection, useHint
		if hinted {
			read, useHint = hint.readProtectionHint, false
		}
		state, err := readTenantProtectionAt(ctx, tenant, read)
		if err == nil && state.Revision == math.MaxInt64 {
			err = errors.New("ScyllaDB protection revision is exhausted")
		}
		if err != nil {
			if hinted && ctx.Err() == nil {
				continue
			}
			return empty, err
		}
		result, changed, err := edit(&state)
		if err != nil || !changed {
			// Only a successful revision CAS can validate a quorum hint. A
			// rejection or no-op must come from an authoritative serial read.
			if !hinted {
				return result, err
			}
			if err := ctx.Err(); err != nil {
				return empty, err
			}
			continue
		}
		attempt++
		before := state.Revision
		state.Revision++
		applied, err := db.compareProtection(ctx, tenant, before, state)
		if err != nil {
			// A serial read proves an idempotent result without issuing another write.
			observed, readErr := readTenantProtection(ctx, db, tenant)
			if readErr == nil {
				confirmed, pending, replayErr := edit(&observed)
				if replayErr == nil && !pending && (matchesAttempt == nil || matchesAttempt(result, confirmed)) {
					return confirmed, nil
				}
			}
			return empty, fmt.Errorf("%w: %w", ErrCommitUnknown, err)
		}
		if applied {
			return result, nil
		}
		if shared && attempt < attempts {
			// Stagger retries when several Hub processes update the same
			// durable protection row. The local queue remains held.
			delay := time.Duration(5+retryrand.IntN(min(40, 5<<(attempt-1)))) * time.Millisecond
			select {
			case <-ctx.Done():
				return empty, ctx.Err()
			case <-time.After(delay):
			}
		}
	}
	return empty, ErrHeadChanged
}

var nativeProtectionQueue tenantOperationQueue

// PinTenantSnapshot preserves an already published snapshot until its matching pin is released.
func (s Snapshot) PinTenantSnapshot(ctx context.Context, id string, kind TenantPinKind) (TenantPin, error) {
	if s.store == nil || s.head.revision == 0 || (kind != TenantPinSnapshot && kind != TenantPinBackup) {
		return TenantPin{}, errors.New("ScyllaDB root pin requires a published snapshot and supported pin kind")
	}
	leave, err := s.enterSnapshotUse()
	if err != nil {
		return TenantPin{}, err
	}
	defer leave()
	return s.store.acquireTenantPin(ctx, TenantPin{Tenant: s.tenant, ID: id, Root: s.head.root, Kind: kind})
}

func (s *TenantStore) acquireTenantPin(ctx context.Context, requested TenantPin) (TenantPin, error) {
	if !storage.ValidRuntimeIdentifier(requested.Tenant) || !storage.ValidRuntimeIdentifier(requested.ID) {
		return TenantPin{}, errors.New("ScyllaDB root pin requires valid tenant and pin identifiers")
	}
	return changeTenantProtectionUsing(ctx, s, requested.Tenant, false, func(state *tenantProtectionState) (TenantPin, bool, error) {
		if requested.isStage() && tenantWriteFreeze(*state).ID != "" {
			return TenantPin{}, false, ErrTenantWriteFrozen
		}
		if current, exists := state.Pins[requested.ID]; exists {
			if current.Kind != requested.Kind || current.Root != requested.Root {
				return TenantPin{}, false, ErrTenantPinChanged
			}
			return current, false, nil
		}
		if state.Collection != nil {
			return TenantPin{}, false, ErrCollectionActive
		}
		if state.Pins == nil {
			state.Pins = make(map[string]TenantPin)
		}
		pin := requested
		pin.Generation = state.Revision + 1
		state.Pins[pin.ID] = pin
		return pin, true, nil
	}, func(attempted, confirmed TenantPin) bool {
		return attempted == confirmed
	})
}

// ReleaseTenantPin cannot release a pin subsequently created with the same identifier.
func (s *TenantStore) ReleaseTenantPin(ctx context.Context, pin TenantPin) error {
	if pin.isStage() || pin.blocksWrites() {
		return ErrTenantPinChanged
	}
	return s.releaseTenantPin(ctx, pin)
}

func (s *TenantStore) releaseTenantPin(ctx context.Context, pin TenantPin) error {
	if !storage.ValidRuntimeIdentifier(pin.Tenant) || !storage.ValidRuntimeIdentifier(pin.ID) || pin.Generation < 1 {
		return ErrTenantPinChanged
	}
	_, err := changeTenantProtection(ctx, s, pin.Tenant, func(state *tenantProtectionState) (struct{}, bool, error) {
		current, exists := state.Pins[pin.ID]
		if !exists {
			return struct{}{}, false, nil
		}
		if current != pin {
			return struct{}{}, false, ErrTenantPinChanged
		}
		delete(state.Pins, pin.ID)
		delete(state.Publications, pin.ID)
		return struct{}{}, true, nil
	})
	return err
}

// BeginTenantCollection snapshots the protected roots and excludes new writers and pins.
func (s *TenantStore) BeginTenantCollection(ctx context.Context, tenant, id string, before time.Time) (TenantCollectionFence, error) {
	return s.beginTenantCollection(ctx, TenantCollectionFence{Tenant: tenant, ID: id, Before: before})
}

func (s *TenantStore) beginTenantCollection(ctx context.Context, requested TenantCollectionFence) (TenantCollectionFence, error) {
	var empty TenantCollectionFence
	tenant, id, before := requested.Tenant, requested.ID, requested.Before
	if !storage.ValidRuntimeIdentifier(tenant) || !storage.ValidRuntimeIdentifier(id) || before.IsZero() {
		return empty, errors.New("ScyllaDB collection requires a tenant, operation identifier and retention watermark")
	}
	current, err := s.Read(ctx, tenant)
	if err != nil {
		return empty, err
	}
	now, err := leaseTime(ctx, current)
	if err != nil {
		return empty, err
	}
	before = before.UTC().Truncate(time.Millisecond)
	if before.After(now) {
		return empty, errors.New("ScyllaDB collection watermark is ahead of the verified clock")
	}
	return changeTenantProtectionUsing(ctx, s, tenant, false, func(state *tenantProtectionState) (TenantCollectionFence, bool, error) {
		if current := state.Collection; current != nil {
			if current.ID != id || current.GraphProject != requested.GraphProject || current.GraphLimit != requested.GraphLimit || current.Knowledge != requested.Knowledge || !current.Before.Equal(before) {
				return empty, false, ErrCollectionActive
			}
			return *current, false, nil
		}
		if tenantWriteFreeze(*state).ID != "" {
			return empty, false, ErrTenantWriteFrozen
		}
		var roots []string
		for _, pin := range state.Pins {
			if pin.isStage() {
				return empty, false, ErrTenantWritesInFlight
			}
			if pin.Root != "" {
				roots = append(roots, pin.Root)
			}
		}
		slices.Sort(roots)
		fence := requested
		fence.Generation, fence.Before, fence.Roots = state.Revision+1, before, slices.Compact(roots)
		state.Collection = &fence
		return fence, true, nil
	}, func(attempted, confirmed TenantCollectionFence) bool {
		return sameTenantCollection(attempted, &confirmed)
	})
}

func sameTenantCollection(fence TenantCollectionFence, current *TenantCollectionFence) bool {
	return current != nil && current.Tenant == fence.Tenant && current.ID == fence.ID && current.Generation == fence.Generation &&
		current.GraphProject == fence.GraphProject && current.GraphLimit == fence.GraphLimit && current.Knowledge == fence.Knowledge
}

func graphCollectionLimit(knowledge bool) int {
	if knowledge {
		return 1000
	}
	return maxCollectionBatch
}

// EndTenantCollection retires the exact maintenance generation.
func (s *TenantStore) EndTenantCollection(ctx context.Context, fence TenantCollectionFence) error {
	if fence.GraphProject != "" {
		return ErrCollectionFenceLost
	}
	return s.endTenantCollection(ctx, fence)
}

func (s *TenantStore) endTenantCollection(ctx context.Context, fence TenantCollectionFence) error {
	if !storage.ValidRuntimeIdentifier(fence.Tenant) || !storage.ValidRuntimeIdentifier(fence.ID) || fence.Generation < 1 {
		return ErrCollectionFenceLost
	}
	_, err := changeTenantProtection(ctx, s, fence.Tenant, func(state *tenantProtectionState) (struct{}, bool, error) {
		if state.Collection == nil {
			return struct{}{}, false, nil
		}
		if !sameTenantCollection(fence, state.Collection) {
			return struct{}{}, false, ErrCollectionFenceLost
		}
		if state.Deletion != nil {
			return struct{}{}, false, ErrCollectionBatchPending
		}
		state.Collection, state.CollectionReceipts = nil, nil
		return struct{}{}, true, nil
	})
	return err
}

func (s *TenantStore) PlanProtectedTenantCollection(ctx context.Context, fence TenantCollectionFence) (TenantNodeCollection, error) {
	var empty TenantNodeCollection
	if !storage.ValidRuntimeIdentifier(fence.Tenant) || !storage.ValidRuntimeIdentifier(fence.ID) || fence.GraphProject != "" {
		return empty, ErrCollectionFenceLost
	}
	db, ok := s.db.(tenantProtectionBackend)
	if !ok {
		return empty, errors.New("ScyllaDB durable tenant protection is unavailable")
	}
	state, err := readTenantProtection(ctx, db, fence.Tenant)
	if err != nil {
		return empty, err
	}
	if !sameTenantCollection(fence, state.Collection) {
		return empty, ErrCollectionFenceLost
	}
	plan, err := s.PlanTenantNodeCollection(ctx, fence.Tenant, state.Collection.Roots, state.Collection.Before)
	if err != nil {
		return empty, err
	}
	state, err = readTenantProtection(ctx, db, fence.Tenant)
	if err != nil {
		return empty, err
	}
	if !sameTenantCollection(fence, state.Collection) {
		return empty, ErrCollectionFenceLost
	}
	return plan, nil
}

func (s *TenantStore) holdTenantWrite(ctx context.Context, tenant string) (TenantPin, error) {
	if _, ok := s.db.(tenantProtectionBackend); !ok {
		return TenantPin{}, nil
	}
	return s.acquireTenantPin(ctx, TenantPin{Tenant: tenant, ID: "stage_" + rand.Text(), Kind: tenantPinWitnessedStage})
}

func (s *TenantStore) finishTenantPin(ctx context.Context, pin TenantPin, resultErr *error) {
	if pin.ID == "" || (pin.isStage() && errors.Is(*resultErr, ErrCommitUnknown)) {
		return
	}
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), leaseClockMargin)
	defer cancel()
	if err := s.releaseTenantPin(cleanup, pin); err != nil {
		if *resultErr == nil && pin.isStage() {
			*resultErr = errors.Join(ErrCommitUnknown, err)
		} else {
			*resultErr = errors.Join(*resultErr, err)
		}
	}
}
