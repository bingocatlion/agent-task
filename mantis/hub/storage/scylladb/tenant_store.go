// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"sync"
	"time"
	"unicode/utf8"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/graphblob"
)

var (
	ErrHeadChanged   = errors.New("ScyllaDB tenant head changed")
	ErrCommitUnknown = errors.New("ScyllaDB tenant commit outcome is unknown")
	ErrNodeIntegrity = errors.New("ScyllaDB tenant node is missing or corrupt")
)

// unresolvedTenantPublication carries the exact pin left by an uncertain head CAS.
type unresolvedTenantPublication struct {
	cause error
	pin   TenantPin
}

func (e unresolvedTenantPublication) Error() string { return e.cause.Error() }
func (e unresolvedTenantPublication) Unwrap() error { return e.cause }

type tenantHead struct {
	revision, epoch int64
	root            string
	committedAt     time.Time
	packed          bool
}

type tenantHeadHintReader interface {
	readHeadHint(context.Context, string) (tenantHead, error)
}

type tenantBackend interface {
	leaseTime(context.Context) (time.Time, error)
	readHead(context.Context, string) (tenantHead, error)
	compareHead(context.Context, string, tenantHead, tenantHead) (bool, error)
	readNode(context.Context, string, string) ([]byte, error)
	insertNode(context.Context, string, string, []byte) error
}

// TenantStore reads and publishes complete tenant snapshots.
type TenantStore struct {
	db            tenantBackend
	close         func()
	taskCreations taskCreationQueue
	taskAuth      transportAuthQueue
	taskPaths     taskBranchHints
	graphBlobs    graphblob.LockingStore
	graphKeys     *storage.ContentKeyring
	contentKeys   *storage.ContentKeyring
}

// Close releases the verified ScyllaDB session.
func (s *TenantStore) Close() { s.close() }

type tenantOperationQueue struct {
	mu    sync.Mutex
	slots map[string]*tenantOperationSlot
}

type tenantOperationSlot struct {
	taken chan struct{}
	users int
}

func (q *tenantOperationQueue) enter(ctx context.Context, key string) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	q.mu.Lock()
	slot := q.slots[key]
	if slot == nil {
		if q.slots == nil {
			q.slots = make(map[string]*tenantOperationSlot)
		}
		slot = &tenantOperationSlot{taken: make(chan struct{}, 1)}
		q.slots[key] = slot
	}
	slot.users++
	q.mu.Unlock()

	select {
	case slot.taken <- struct{}{}:
	case <-ctx.Done():
		q.releaseReference(key, slot)
		return nil, ctx.Err()
	}
	leave := func() {
		<-slot.taken
		q.releaseReference(key, slot)
	}
	if err := ctx.Err(); err != nil {
		leave()
		return nil, err
	}
	return leave, nil
}

func (q *tenantOperationQueue) releaseReference(key string, slot *tenantOperationSlot) {
	q.mu.Lock()
	defer q.mu.Unlock()
	slot.users--
	if slot.users == 0 {
		delete(q.slots, key)
	}
}

func (q *tenantOperationQueue) occupied(key string) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.slots[key] != nil
}

// Snapshot observes one published root. OpenSnapshot protects it until Close.
type Snapshot struct {
	store          *TenantStore
	tenant         string
	head           tenantHead
	readScope      *snapshotReadScope
	precedingStage TenantPin
	useTaskPaths   bool
	verifiedNodes  map[string]treeNode // Scoped to a pinned read or a single mutation attempt.
	verifiedLeaves map[string][]byte   // Exact values reached under this pinned root.
	verifiedStage  map[string]struct{} // Previously staged by this invocation. Verify again before reuse.
	pending        map[string]Mutation // Accepted commands in the current unpublished task batch.
}

// Mutation replaces or deletes one named value in a tenant snapshot.
type Mutation struct {
	Key    string
	Value  []byte
	Delete bool
}

// Read obtains the serial read barrier for a tenant. A missing tenant has revision zero.
func (s *TenantStore) Read(ctx context.Context, tenant string) (Snapshot, error) {
	return s.readSnapshot(ctx, tenant, s.db.readHead)
}

func (s *TenantStore) readSnapshot(ctx context.Context, tenant string, readHead func(context.Context, string) (tenantHead, error)) (Snapshot, error) {
	if !storage.ValidRuntimeIdentifier(tenant) {
		return Snapshot{}, errors.New("invalid ScyllaDB tenant identifier")
	}
	head, err := readHead(ctx, tenant)
	if err != nil {
		return Snapshot{}, err
	}
	if !validTenantHead(head) {
		return Snapshot{}, errors.New("ScyllaDB tenant head is invalid")
	}
	return Snapshot{store: s, tenant: tenant, head: head}, nil
}

func (s Snapshot) Version() (revision, storageEpoch int64) { return s.head.revision, s.head.epoch }

// Apply persists the new immutable path, then conditionally advances the tenant head once.
func (s Snapshot) Apply(ctx context.Context, changes []Mutation) (Snapshot, error) {
	return s.apply(ctx, changes, time.Time{}, nil)
}

func (s Snapshot) apply(ctx context.Context, changes []Mutation, deadline time.Time, check func(context.Context) (time.Time, error)) (Snapshot, error) {
	return s.applyWithStage(ctx, changes, deadline, check, TenantPin{})
}

func (s Snapshot) applyWithStage(ctx context.Context, changes []Mutation, deadline time.Time,
	check func(context.Context) (time.Time, error), pin TenantPin,
) (_ Snapshot, resultErr error) {
	setTaskCreationPhase(ctx, taskCreationStage)
	if s.store == nil || len(changes) == 0 || s.head.revision == math.MaxInt64 || s.head.epoch == math.MaxInt64 {
		return Snapshot{}, errors.New("ScyllaDB mutation requires a valid snapshot, changes and revision")
	}
	for _, change := range changes {
		if change.Key == "" || !utf8.ValidString(change.Key) {
			return Snapshot{}, errors.New("ScyllaDB node key must be nonempty UTF-8")
		}
	}
	leave, err := s.enterSnapshotUse()
	if err != nil {
		return Snapshot{}, err
	}
	defer leave()
	hintReader, hasHint := s.store.db.(tenantHeadHintReader)
	lateHint := pin.ID != "" && hasHint
	if pin.ID == "" {
		pin, err = s.store.holdTenantWrite(ctx, s.tenant)
		if err != nil {
			return Snapshot{}, err
		}
		defer s.store.finishTenantPin(ctx, pin, &resultErr)
	}
	if pin.ID != "" && !lateHint {
		current, err := s.store.Read(ctx, s.tenant)
		if err != nil {
			return Snapshot{}, err
		}
		if !sameTenantHeadPosition(current.head, s.head) {
			return Snapshot{}, ErrHeadChanged
		}
	}
	root, err := s.stageTenantNodes(ctx, changes, hintReader, lateHint)
	if err != nil {
		return Snapshot{}, err
	}
	if err := ctx.Err(); err != nil {
		return Snapshot{}, err
	}
	now := s.observedTime()
	if check != nil {
		observed, err := check(ctx)
		if err != nil {
			return Snapshot{}, err
		}
		now = observed
	}
	if !deadline.IsZero() {
		if !deadline.After(now) {
			return Snapshot{}, runtimeFault("UNAUTHORIZED", "The Agent credential expired before publication.")
		}
		commitCtx, cancel := context.WithDeadline(ctx, deadline)
		defer cancel()
		ctx = commitCtx
	}
	next := tenantHead{revision: s.head.revision + 1, epoch: max(s.head.epoch, 1), root: root, committedAt: now,
		packed: s.head.packed || slices.ContainsFunc(changes, func(change Mutation) bool {
			return !change.Delete && packedTaskRecord(change.Key, change.Value)
		})}
	setTaskCreationPhase(ctx, taskCreationWitness)
	if err := s.store.prepareTenantPublication(ctx, pin, s.head, next); err != nil {
		return Snapshot{}, err
	}
	setTaskCreationPhase(ctx, taskCreationHead)
	applied, err := s.store.db.compareHead(ctx, s.tenant, s.head, next)
	if err != nil {
		if pin.ID != "" {
			observed, readErr := s.store.Read(ctx, s.tenant)
			if readErr == nil && sameTenantHeadPosition(observed.head, next) &&
				observed.head.committedAt.Equal(next.committedAt) && ctx.Err() == nil {
				return observed, nil
			}
		}
		return Snapshot{}, unresolvedTenantPublication{cause: fmt.Errorf("%w: %w", ErrCommitUnknown, err), pin: pin}
	}
	if !applied {
		return Snapshot{}, ErrHeadChanged
	}
	if check != nil && ctx.Err() != nil {
		return Snapshot{}, unresolvedTenantPublication{cause: fmt.Errorf("%w: %w", ErrCommitUnknown, ctx.Err()), pin: pin}
	}
	s.head, s.readScope, s.verifiedNodes, s.verifiedStage = next, nil, nil, nil
	return s, nil
}

const stageHeadRecheckInterval = 8 * time.Millisecond

// stageTenantNodes isolates cancelable immutable work from the publication CAS.
func (s Snapshot) stageTenantNodes(ctx context.Context, changes []Mutation, reader tenantHeadHintReader,
	lateHint bool,
) (_ string, resultErr error) {
	if lateHint && ctx.Value(competingPublicationKey{}) != nil {
		stage, finish := s.watchStagingHead(ctx, reader)
		defer func() {
			if finish() && (resultErr == nil || errors.Is(resultErr, context.Canceled)) {
				resultErr = ErrHeadChanged
			}
		}()
		ctx = stage
	}
	tree := nodeTree{snapshot: s, staged: make(map[string][]byte)}
	root := s.head.root
	var err error
	for batch := range slices.Chunk(changes, 64) {
		// Resolve independent base-root paths together. Edits still apply in their
		// original order to the copy-on-write tree, including repeated keys.
		if s.verifiedNodes != nil && len(batch) > 1 {
			keys := make([]string, 0, len(batch))
			for _, change := range batch {
				keys = append(keys, change.Key)
			}
			if err := s.prefetchPinnedKeys(ctx, keys, nil); err != nil {
				return "", err
			}
		}
		for _, change := range batch {
			root, err = tree.change(ctx, root, change)
			if err != nil {
				return "", err
			}
		}
	}
	if lateHint {
		// The reserved read pin protects the admitted root. A quorum hint can
		// discard old staged work, while the final CAS alone authorizes publication.
		if err := s.checkStagingHead(ctx, reader); err != nil {
			return "", err
		}
	}
	if err := tree.persist(ctx, root); err != nil {
		return "", err
	}
	return root, nil
}

func (s Snapshot) checkStagingHead(ctx context.Context, reader tenantHeadHintReader) error {
	current, err := s.store.readSnapshot(ctx, s.tenant, reader.readHeadHint)
	if err != nil {
		return err
	}
	if current.head.revision > s.head.revision || current.head.epoch > s.head.epoch {
		return ErrHeadChanged
	}
	return nil
}

func (s Snapshot) watchStagingHead(ctx context.Context, reader tenantHeadHintReader) (context.Context, func() bool) {
	stage, cancel := context.WithCancelCause(ctx)
	var watcher sync.WaitGroup
	watcher.Go(func() {
		tick := time.NewTicker(stageHeadRecheckInterval)
		defer tick.Stop()
		for {
			select {
			case <-stage.Done():
				return
			case <-tick.C:
				if errors.Is(s.checkStagingHead(stage, reader), ErrHeadChanged) {
					cancel(ErrHeadChanged)
					return
				}
			}
		}
	})
	return stage, func() bool {
		cancel(nil)
		watcher.Wait()
		return errors.Is(context.Cause(stage), ErrHeadChanged)
	}
}

func (s Snapshot) observedTime() time.Time {
	now := time.Now().UTC().Truncate(time.Millisecond)
	if now.Before(s.head.committedAt) {
		return s.head.committedAt
	}
	return now
}

// Get reads one value through the original pinned root.
func (s Snapshot) Get(ctx context.Context, key string) (_ []byte, _ bool, resultErr error) {
	if s.store == nil || key == "" || !utf8.ValidString(key) {
		return nil, false, errors.New("ScyllaDB lookup requires a valid snapshot and nonempty UTF-8 key")
	}
	leave, err := s.protectSnapshotRead(ctx, TenantPinSnapshot, &resultErr)
	if err != nil {
		return nil, false, err
	}
	defer leave()
	if edit, found := s.pending[key]; found {
		if edit.Delete {
			return nil, false, ctx.Err()
		}
		return bytes.Clone(edit.Value), true, ctx.Err()
	}
	if value, found := s.verifiedLeaves[key]; found {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		return bytes.Clone(value), true, nil
	}
	tree := nodeTree{snapshot: s}
	_, _, leaf, err := tree.walk(ctx, s.head.root, keyDigest(key))
	if err != nil {
		return nil, false, err
	}
	if leaf.Key != key {
		return nil, false, nil
	}
	if s.verifiedNodes != nil {
		return bytes.Clone(leaf.Value), true, nil
	}
	return leaf.Value, true, nil
}
