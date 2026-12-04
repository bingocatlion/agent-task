// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"crypto/rand"
	"errors"
	"sync"
)

var ErrSnapshotClosed = errors.New("ScyllaDB tenant snapshot is closed")

// Copies of one opened snapshot share the lifetime of its durable pin.
type snapshotReadScope struct {
	mu     sync.RWMutex
	pin    TenantPin
	closed bool
}

// OpenSnapshot protects a published root for a sequence of reads. Close releases it.
func (s *TenantStore) OpenSnapshot(ctx context.Context, tenant string) (Snapshot, error) {
	for range runtimeCASAttempts {
		view, err := s.Read(ctx, tenant)
		if err != nil {
			return Snapshot{}, err
		}
		_, durable := s.db.(tenantProtectionBackend)
		if !durable || view.head.root == "" {
			view.readScope = &snapshotReadScope{}
			return view, nil
		}
		pin, err := view.PinTenantSnapshot(ctx, "read_"+rand.Text(), TenantPinSnapshot)
		if err != nil {
			return Snapshot{}, err
		}
		view.readScope = &snapshotReadScope{pin: pin}
		current, err := s.Read(ctx, tenant)
		if err == nil && sameTenantHeadPosition(current.head, view.head) {
			return view, nil
		}
		// The pointer may have advanced before registration. No node was read.
		view.finishSnapshotRead(ctx, &err)
		if err != nil {
			return Snapshot{}, err
		}
	}
	return Snapshot{}, ErrHeadChanged
}

// Close releases an opened snapshot once in-flight accesses have finished.
// After a failed release the same handle can retry Close.
func (s Snapshot) Close(ctx context.Context) error {
	scope := s.readScope
	if scope == nil {
		return nil
	}
	scope.mu.Lock()
	defer scope.mu.Unlock()
	scope.closed = true
	if scope.pin.ID == "" {
		return nil
	}
	if err := s.store.ReleaseTenantPin(ctx, scope.pin); err != nil {
		return err
	}
	scope.pin = TenantPin{}
	return nil
}

func (s Snapshot) finishSnapshotRead(ctx context.Context, resultErr *error) {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), leaseClockMargin)
	defer cancel()
	if err := s.Close(cleanup); err != nil {
		*resultErr = errors.Join(*resultErr, err)
	}
}

func (s Snapshot) enterSnapshotUse() (func(), error) {
	scope := s.readScope
	if scope == nil {
		return func() {}, nil
	}
	scope.mu.RLock()
	if scope.closed {
		scope.mu.RUnlock()
		return nil, ErrSnapshotClosed
	}
	return scope.mu.RUnlock, nil
}

// A bare head observation can still be read safely for a single operation.
func (s Snapshot) protectSnapshotRead(ctx context.Context, kind TenantPinKind, resultErr *error) (func(), error) {
	if s.readScope != nil {
		return s.enterSnapshotUse()
	}
	if _, durable := s.store.db.(tenantProtectionBackend); !durable || s.head.root == "" {
		return func() {}, nil
	}
	pin, err := s.PinTenantSnapshot(ctx, "read_"+rand.Text(), kind)
	if err != nil {
		return nil, err
	}
	return func() { s.store.finishTenantPin(ctx, pin, resultErr) }, nil
}
