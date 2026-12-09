// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

type nativeMutationProtectionFixture struct {
	*protectionTestBackend
	group string
}

func (db nativeMutationProtectionFixture) protectionGroup() string { return db.group }

func runtimeMutationScopeFixture(t *testing.T) (*TenantStore, *protectionTestBackend, storage.ProjectKey) {
	t.Helper()
	db := newProtectionTestBackend()
	s := &TenantStore{db: nativeMutationProtectionFixture{protectionTestBackend: db, group: t.Name()}}
	key, _ := setupRuntimeFixture(t, s)
	return s, db, key
}

func TestScyllaRuntimeMutationPairsPinsAndReconcilesAdmissionReply(t *testing.T) {
	s, db, key := runtimeMutationScopeFixture(t)
	ctx := t.Context()
	prior, err := s.tenantProtection(ctx, key.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	db.loseReply = true
	view, stage, err := s.openRuntimeMutationSnapshot(ctx, key.Tenant, nil)
	if err != nil {
		t.Fatalf("lost admission reply: %v", err)
	}
	mid, err := s.tenantProtection(ctx, key.Tenant)
	read := view.readScope.pin
	if err != nil || read.Root != view.head.root || read.Generation != stage.Generation ||
		mid.Revision != prior.Revision+1 || mid.Pins[read.ID] != read || mid.Pins[stage.ID] != stage {
		t.Fatalf("paired admission did not reconcile its original revision: %+v, %v", mid, err)
	}
	_, err = view.applyWithStage(ctx, []Mutation{{Key: "fixture", Value: []byte("committed")}}, time.Time{}, nil, stage)
	if err != nil {
		t.Fatal(err)
	}
	view.finishRuntimeMutationSnapshot(ctx, stage, false, &err)
	if err != nil {
		t.Fatal(err)
	}
	current, err := s.tenantProtection(ctx, key.Tenant)
	if err != nil || current.Revision != prior.Revision+3 || len(current.Pins) != 0 || len(current.Publications) != 0 {
		t.Fatalf("expected one admission, one witness and one release: %+v, %v", current, err)
	}
}

type canceledMutationAdmissionFixture struct {
	nativeMutationProtectionFixture
	cancel context.CancelFunc
}

func (db *canceledMutationAdmissionFixture) readProtection(ctx context.Context, tenant string) (tenantProtectionState, error) {
	if err := ctx.Err(); err != nil {
		return tenantProtectionState{}, err
	}
	return db.protectionTestBackend.readProtection(ctx, tenant)
}

func (db *canceledMutationAdmissionFixture) compareProtection(ctx context.Context, tenant string, before int64, after tenantProtectionState) (bool, error) {
	applied, err := db.protectionTestBackend.compareProtection(ctx, tenant, before, after)
	if applied && err == nil && db.cancel != nil {
		db.cancel()
		db.cancel = nil
		return false, context.Canceled
	}
	return applied, err
}

func TestScyllaRuntimeMutationReleasesPinsAfterCanceledAdmission(t *testing.T) {
	s, db, key := runtimeMutationScopeFixture(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	s.db = &canceledMutationAdmissionFixture{nativeMutationProtectionFixture: nativeMutationProtectionFixture{
		protectionTestBackend: db, group: t.Name(),
	}, cancel: cancel}
	if _, _, err := s.openRuntimeMutationSnapshot(ctx, key.Tenant, nil); !errors.Is(err, ErrCommitUnknown) {
		t.Fatalf("unconfirmed registration error = %v", err)
	}
	state, err := s.tenantProtection(t.Context(), key.Tenant)
	if err != nil || len(state.Pins) != 0 || len(state.Publications) != 0 {
		t.Fatalf("unknown admission left unpublished state: %+v, %v", state, err)
	}
}

func TestScyllaRuntimeMutationRetriesUnconfirmedAdmissionBeforeExecutingCommand(t *testing.T) {
	// given
	s, db, key := runtimeMutationScopeFixture(t)
	ctx := t.Context()
	input := taskBatch(key, testAgentBearer, "retry-admission")
	db.failCAS = true

	// when
	rows, err := s.CreateRuntimeTasks(ctx, input)

	// then
	if err != nil || len(rows) != 1 {
		t.Fatalf("task creation failed after an admission that never published: %v", err)
	}
	peer := &TenantStore{db: s.db}
	replayed, err := peer.CreateRuntimeTasks(ctx, input)
	if err != nil || len(replayed) != 1 || replayed[0].ID != rows[0].ID {
		t.Fatalf("original receipt was not replayed: %+v, %v", replayed, err)
	}
	page, err := peer.ReadRuntimeProjectEvents(ctx, key, testOwnerBearer, 0, true)
	if err != nil || len(page.Items) != 1 || page.Items[0].TaskID != rows[0].ID {
		t.Fatalf("admission retry did not publish exactly one event: %+v, %v", page, err)
	}
	state, err := peer.tenantProtection(ctx, key.Tenant)
	if err != nil || len(state.Pins) != 0 || len(state.Publications) != 0 {
		t.Fatalf("admission retry kept abandoned protection: %+v, %v", state, err)
	}
}

func TestScyllaRuntimeMutationLeavesCollectionAvailableDuringReadOnlyPolling(t *testing.T) {
	s, _, key := runtimeMutationScopeFixture(t)
	ctx := t.Context()
	_, err := runRuntimeMutation(ctx, s, key.Tenant, func(tx *runtimeMutation) (struct{}, error) {
		var empty struct{}
		fence, err := s.BeginTenantCollection(ctx, key.Tenant, "maintenance-during-poll", time.Now().Add(-time.Hour))
		if err != nil {
			return empty, err
		}
		if _, err := projectRecord(ctx, tx.snapshot, key.Project); err != nil {
			return empty, err
		}
		return empty, s.EndTenantCollection(ctx, fence)
	})
	if err != nil {
		t.Fatalf("a read-only poll prevented graph maintenance: %v", err)
	}
}

func TestScyllaRuntimeMutationKeepsReadPinDuringStageRecovery(t *testing.T) {
	s, _, key := runtimeMutationScopeFixture(t)
	ctx := t.Context()
	view, stage, err := s.openRuntimeMutationSnapshot(ctx, key.Tenant, nil)
	if err != nil {
		t.Fatal(err)
	}
	if recovery, err := s.RecoverTenantPublication(ctx, stage); err != nil || recovery.Outcome != publicationAborted {
		t.Fatalf("could not recover the unprepared stage: %+v, %v", recovery, err)
	}
	fence, err := s.BeginTenantCollection(ctx, key.Tenant, "collection-after-recovery", time.Now().Add(-time.Hour))
	if err != nil || len(fence.Roots) != 1 || fence.Roots[0] != view.head.root {
		t.Fatalf("collection did not capture the surviving read pin: %+v, %v", fence, err)
	}
	if _, err := projectRecord(ctx, view, key.Project); err != nil {
		t.Fatalf("recovering the write pin blocked the guarded read: %v", err)
	}
	_, err = view.applyWithStage(ctx, []Mutation{{Key: "retired-stage", Value: []byte("must not publish")}}, time.Time{}, nil, stage)
	if !errors.Is(err, ErrTenantPinChanged) {
		t.Fatalf("a recovered stage could still publish: %v", err)
	}
	readErr := error(nil)
	view.finishRuntimeMutationSnapshot(ctx, stage, false, &readErr)
	if readErr != nil {
		t.Fatal(readErr)
	}
	if err := s.EndTenantCollection(ctx, fence); err != nil {
		t.Fatal(err)
	}
	current, err := s.Read(ctx, key.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	if _, found, err := current.Get(ctx, "retired-stage"); err != nil || found {
		t.Fatalf("a retired write became visible: found=%v, error=%v", found, err)
	}
}

func TestScyllaRuntimeMutationLeavesWitnessAfterUnknownCommit(t *testing.T) {
	s, db, key := runtimeMutationScopeFixture(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	db.beforeCAS, db.loseCASReply = cancel, true
	_, err := runtimeMutationAttempt(ctx, s, key.Tenant, true, func(tx *runtimeMutation) (bool, error) {
		return true, tx.put("ambiguous-fixture", "published")
	}, nil, nil)
	if !errors.Is(err, ErrCommitUnknown) {
		t.Fatalf("publication timeout was not retained: %v", err)
	}
	db.beforeCAS = nil
	state, err := s.tenantProtection(t.Context(), key.Tenant)
	if err != nil || len(state.Pins) != 1 || len(state.Publications) != 1 {
		t.Fatalf("expected only the unresolved stage and its witness: %+v, %v", state, err)
	}
	for _, pin := range state.Pins {
		if recovery, err := s.RecoverTenantPublication(t.Context(), pin); err != nil || recovery.Outcome != publicationPublished {
			t.Fatalf("published witness could not be recovered: %+v, %v", recovery, err)
		}
	}
}

func TestScyllaRuntimeMutationReplaysFrozenSourceWithoutWritePin(t *testing.T) {
	s, _, key := runtimeMutationScopeFixture(t)
	ctx := t.Context()
	input := taskBatch(key, testAgentBearer, "before-freeze")
	items, err := s.CreateRuntimeTasks(ctx, input)
	if err != nil || len(items) != 1 {
		t.Fatalf("initial command = %+v, %v", items, err)
	}
	fence, err := s.BeginTenantWriteFreeze(ctx, key.Tenant, "freeze-write-admission")
	if err != nil {
		t.Fatal(err)
	}
	view, stage, err := s.openRuntimeMutationSnapshot(ctx, key.Tenant, nil)
	if err != nil || stage.ID != "" || view.readScope.pin.ID == "" {
		t.Fatalf("frozen source did not open a read-only scope: %+v, %v", stage, err)
	}
	view.finishRuntimeMutationSnapshot(ctx, stage, false, &err)
	if err != nil {
		t.Fatal(err)
	}
	replayed, err := s.CreateRuntimeTasks(ctx, input)
	if err != nil || len(replayed) != 1 || replayed[0].ID != items[0].ID {
		t.Fatalf("the frozen source did not return its durable receipt: %+v, %v", replayed, err)
	}
	input.RequestID = "while-frozen"
	if _, err := s.CreateRuntimeTasks(ctx, input); !errors.Is(err, ErrTenantWriteFrozen) {
		t.Fatalf("unexpected new write result on the frozen source: %v", err)
	}
	if err := s.EndTenantWriteFreeze(ctx, fence); err != nil {
		t.Fatal(err)
	}
}

type mutationHeadHintFixture struct {
	nativeMutationProtectionFixture
	hint                   tenantHead
	hintReads, serialReads int
	afterHeadRead          func()
}

func (db *mutationHeadHintFixture) readHeadHint(context.Context, string) (tenantHead, error) {
	db.hintReads++
	return db.hint, nil
}

func (db *mutationHeadHintFixture) readHead(ctx context.Context, tenant string) (tenantHead, error) {
	db.serialReads++
	head, err := db.protectionTestBackend.readHead(ctx, tenant)
	if callback := db.afterHeadRead; callback != nil {
		db.afterHeadRead = nil
		callback()
	}
	return head, err
}

func TestScyllaRuntimeMutation_ConfirmsPinnedHead_WhenQuorumHintLags(t *testing.T) {
	// given
	s, db, key := runtimeMutationScopeFixture(t)
	ctx := t.Context()
	stale, err := s.Read(ctx, key.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	current, err := stale.Apply(ctx, []Mutation{{Key: "hint-fixture", Value: []byte("current root")}})
	if err != nil {
		t.Fatal(err)
	}
	backend := &mutationHeadHintFixture{
		nativeMutationProtectionFixture: nativeMutationProtectionFixture{protectionTestBackend: db, group: t.Name()},
		hint:                            stale.head,
	}
	s.db = backend
	prior, err := s.tenantProtection(ctx, key.Tenant)
	if err != nil {
		t.Fatal(err)
	}

	// when
	view, stage, err := s.openRuntimeMutationSnapshot(ctx, key.Tenant, nil)
	if err != nil {
		t.Fatal(err)
	}

	// then
	t.Cleanup(func() {
		var err error
		view.finishRuntimeMutationSnapshot(ctx, stage, false, &err)
		if err != nil {
			t.Error(err)
		}
	})
	state, err := s.tenantProtection(ctx, key.Tenant)
	if err != nil || view.head != current.head || len(state.Pins) != 2 ||
		state.Pins[view.readScope.pin.ID].Root != current.head.root || state.Pins[stage.ID] != stage {
		t.Fatalf("expected only current root and its paired stage: head=%+v protection=%+v err=%v", view.head, state, err)
	}
	if backend.hintReads != 1 || backend.serialReads != 2 {
		t.Fatalf("admission used %d quorum hints and %d serial confirmations, want 1 and 2", backend.hintReads, backend.serialReads)
	}
	if changes := state.Revision - prior.Revision; changes != 2 {
		t.Fatalf("stale admission used %d protection commits, want initial reservation and one exchange", changes)
	}
}

func TestScyllaRuntimeMutationExchangesStalePinsAcrossInterruptedResponse(t *testing.T) {
	for _, sample := range []struct {
		name   string
		cancel bool
	}{
		{name: "reply lost after exchange commits"},
		{name: "request canceled before exchange", cancel: true},
	} {
		t.Run(sample.name, func(t *testing.T) {
			s, db, key := runtimeMutationScopeFixture(t)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			stale, err := s.Read(ctx, key.Tenant)
			if err != nil {
				t.Fatal(err)
			}
			current, err := stale.Apply(ctx, []Mutation{{Key: "exchange-fixture", Value: []byte("new head")}})
			if err != nil {
				t.Fatal(err)
			}
			prior, err := s.tenantProtection(ctx, key.Tenant)
			if err != nil {
				t.Fatal(err)
			}
			s.db = &mutationHeadHintFixture{
				nativeMutationProtectionFixture: nativeMutationProtectionFixture{protectionTestBackend: db, group: t.Name()},
				hint:                            stale.head,
				afterHeadRead: func() {
					if sample.cancel {
						cancel()
					} else {
						db.loseReply = true
					}
				},
			}
			view, stage, err := s.openRuntimeMutationSnapshot(ctx, key.Tenant, nil)
			state, readErr := s.tenantProtection(t.Context(), key.Tenant)
			if readErr != nil || state.Revision != prior.Revision+2 || len(state.Publications) != 0 {
				t.Fatalf("unexpected protection after the interrupted exchange: %+v, %v", state, readErr)
			}
			if sample.cancel {
				if !errors.Is(err, context.Canceled) || len(state.Pins) != 0 {
					t.Fatalf("cancel did not retire the unused prior reservation: %v, %+v", err, state.Pins)
				}
				return
			}
			if err != nil || view.head != current.head || len(state.Pins) != 2 || state.Pins[stage.ID] != stage ||
				state.Pins[view.readScope.pin.ID].Root != current.head.root {
				t.Fatalf("response recovery did not return the exchanged reservation: %v, %+v", err, state.Pins)
			}
			view.finishRuntimeMutationSnapshot(t.Context(), stage, false, &err)
			if err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestScyllaRuntimeMutationRetiresReservationAfterKnownRetriesAreExhausted(t *testing.T) {
	writer, memory, key := runtimeMutationScopeFixture(t)
	peer := &TenantStore{db: nativeMutationProtectionFixture{protectionTestBackend: memory, group: t.Name() + "-peer"}}
	ctx := t.Context()
	fixture := &taskCreationRetryFixture{nativeMutationProtectionFixture: writer.db.(nativeMutationProtectionFixture), inserts: make(map[string]int)}
	var attempts byte
	fixture.beforeCompare = func(previous, _ tenantHead) {
		attempts++
		view := Snapshot{store: peer, tenant: key.Tenant, head: previous}
		if _, err := view.Apply(ctx, []Mutation{{Key: "peer-update", Value: []byte{attempts}}}); err != nil {
			t.Fatalf("peer did not advance the committed head: %v", err)
		}
	}
	writer.db = fixture
	_, err := runRuntimeMutationWithStage(ctx, writer, key.Tenant, true, func(tx *runtimeMutation) (bool, error) {
		return true, tx.put("stale-update", "unpublished")
	})
	assertRuntimeFault(t, err, "CONFLICT")
	state, err := writer.tenantProtection(ctx, key.Tenant)
	if err != nil || attempts != runtimeCASAttempts || len(state.Pins) != 0 || len(state.Publications) != 0 {
		t.Fatalf("known retry limit left a reservation: attempts=%d state=%+v, %v", attempts, state, err)
	}
	view, err := peer.Read(ctx, key.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	if _, found, err := view.Get(ctx, "stale-update"); err != nil || found {
		t.Fatalf("the exhausted request published a stale mutation: %v", err)
	}
}

type stageHeadHintFixture struct {
	mutationHeadHintFixture
	advance func()
	staged  atomic.Int64
}

func (db *stageHeadHintFixture) readNode(ctx context.Context, tenant, ref string) ([]byte, error) {
	if advance := db.advance; advance != nil {
		db.advance = nil
		advance()
	}
	return db.protectionTestBackend.readNode(ctx, tenant, ref)
}

func (db *stageHeadHintFixture) insertNode(ctx context.Context, tenant, ref string, body []byte) error {
	db.staged.Add(1)
	return db.protectionTestBackend.insertNode(ctx, tenant, ref, body)
}

func TestScyllaMutationUsesLateHeadHintOnlyToDiscardObsoleteStaging(t *testing.T) {
	for _, scenario := range []struct {
		name        string
		advancePeer bool
		refreshHint bool
	}{
		{name: "newer position skips obsolete node writes", advancePeer: true, refreshHint: true},
		{name: "older hint does not block a current root"},
		{name: "older hint cannot bypass final head CAS", advancePeer: true},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			store, db, key := runtimeMutationScopeFixture(t)
			ctx := t.Context()
			peer := &TenantStore{db: store.db}
			old, err := peer.Read(ctx, key.Tenant)
			if err != nil {
				t.Fatal(err)
			}
			current, err := old.Apply(ctx, []Mutation{{Key: "current-root", Value: []byte("ready")}})
			if err != nil {
				t.Fatal(err)
			}
			backend := &stageHeadHintFixture{mutationHeadHintFixture: mutationHeadHintFixture{
				nativeMutationProtectionFixture: nativeMutationProtectionFixture{protectionTestBackend: db, group: t.Name()},
				hint:                            current.head,
			}}
			store.db = backend
			view, stage, err := store.openRuntimeMutationSnapshot(ctx, key.Tenant, nil)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				var err error
				view.finishRuntimeMutationSnapshot(context.Background(), stage, false, &err)
				if err != nil {
					t.Error(err)
				}
			})
			backend.hint = old.head
			if scenario.advancePeer {
				backend.advance = func() {
					next, err := current.Apply(ctx, []Mutation{{Key: "peer-write", Value: []byte("committed")}})
					if err != nil {
						t.Fatal(err)
					}
					if scenario.refreshHint {
						backend.hint = next.head
					}
				}
			}
			_, err = view.applyWithStage(ctx, []Mutation{{Key: "candidate-write", Value: []byte("candidate")}}, time.Time{}, nil, stage)
			if scenario.advancePeer && !errors.Is(err, ErrHeadChanged) || !scenario.advancePeer && err != nil {
				t.Errorf("unexpected write result: %v", err)
			}
			if scenario.refreshHint && backend.staged.Load() != 0 {
				t.Errorf("staged %d obsolete nodes despite the more recent quorum hint", backend.staged.Load())
			}
			if backend.hintReads != 2 || backend.serialReads != 1 {
				t.Errorf("expected a single serial admission and a late quorum observation, got %d serial reads and %d hints", backend.serialReads, backend.hintReads)
			}
			root, err := peer.Read(ctx, key.Tenant)
			if err != nil {
				t.Fatal(err)
			}
			if _, found, err := root.Get(ctx, "candidate-write"); err != nil || found == scenario.advancePeer {
				t.Fatalf("candidate published in the wrong case: %v, %v", found, err)
			}
			if _, found, err := root.Get(ctx, "peer-write"); err != nil || found != scenario.advancePeer {
				t.Fatalf("peer write did not survive: %v, %v", found, err)
			}
		})
	}
}

type blockedStageHeadFixture struct {
	nativeMutationProtectionFixture
	staging chan struct{}
}

func (db *blockedStageHeadFixture) readHeadHint(ctx context.Context, tenant string) (tenantHead, error) {
	return db.protectionTestBackend.readHead(ctx, tenant)
}

func (db *blockedStageHeadFixture) insertNode(ctx context.Context, _ string, _ string, _ []byte) error {
	select {
	case db.staging <- struct{}{}:
	default:
	}
	<-ctx.Done()
	return ctx.Err()
}

func TestScyllaMutationStopsStagingAfterPeerPublishes(t *testing.T) {
	store, db, key := runtimeMutationScopeFixture(t)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	peer := &TenantStore{db: store.db}
	backend := &blockedStageHeadFixture{
		nativeMutationProtectionFixture: nativeMutationProtectionFixture{protectionTestBackend: db, group: t.Name()},
		staging:                         make(chan struct{}, 1),
	}
	store.db = backend
	view, stage, err := store.openRuntimeMutationSnapshot(ctx, key.Tenant, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		var cleanupErr error
		view.finishRuntimeMutationSnapshot(t.Context(), stage, false, &cleanupErr)
		if cleanupErr != nil {
			t.Error(cleanupErr)
		}
	}()

	peerDone := make(chan error, 1)
	go func() {
		select {
		case <-ctx.Done():
			peerDone <- ctx.Err()
			return
		case <-backend.staging:
		}
		current, err := peer.Read(ctx, key.Tenant)
		if err == nil {
			_, err = current.Apply(ctx, []Mutation{{Key: "peer-write", Value: []byte("committed")}})
		}
		peerDone <- err
	}()
	var competing bool
	batch := context.WithValue(ctx, competingPublicationKey{}, &competing)
	_, stageErr := view.applyWithStage(batch, []Mutation{{Key: "candidate-write", Value: []byte("obsolete")}}, time.Time{}, nil, stage)
	if err := <-peerDone; err != nil {
		t.Fatalf("peer failed to publish while staging was blocked: %v", err)
	}
	if !errors.Is(stageErr, ErrHeadChanged) {
		t.Fatalf("obsolete staging returned %v, want head changed", stageErr)
	}
	state, err := store.tenantProtection(ctx, key.Tenant)
	if err != nil || state.Pins[stage.ID] != stage || len(state.Publications) != 0 {
		t.Fatalf("obsolete staging lost its retry protection or prepared a publication: %+v, %v", state, err)
	}
	current, err := peer.Read(ctx, key.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	assertNode(t, current, "peer-write", "committed", true)
	assertNode(t, current, "candidate-write", "", false)
}

type orderedStageHintFixture struct {
	nativeMutationProtectionFixture
	beforeHeadHint func()
}

func (db *orderedStageHintFixture) readHeadHint(ctx context.Context, tenant string) (tenantHead, error) {
	if before := db.beforeHeadHint; before != nil {
		db.beforeHeadHint = nil
		before()
	}
	return db.protectionTestBackend.readHead(ctx, tenant)
}

func (db *orderedStageHintFixture) readProtectionHint(ctx context.Context, tenant string) (tenantProtectionState, error) {
	return db.protectionTestBackend.readProtection(ctx, tenant)
}

func TestScyllaRuntimeMutationWaitsForEarlierStageOnSameRoot(t *testing.T) {
	for _, outcome := range []string{"published", "released", "stalled"} {
		t.Run(outcome, func(t *testing.T) {
			writer, memory, key := runtimeMutationScopeFixture(t)
			ctx := t.Context()
			peer := &TenantStore{db: writer.db}
			backend := &orderedStageHintFixture{nativeMutationProtectionFixture: nativeMutationProtectionFixture{
				protectionTestBackend: memory, group: t.Name(),
			}}
			writer.db = backend
			lead, leadStage, err := peer.openRuntimeMutationSnapshot(ctx, key.Tenant, nil)
			if err != nil {
				t.Fatal(err)
			}
			releaseLead := func() {
				t.Helper()
				var err error
				lead.finishRuntimeMutationSnapshot(ctx, leadStage, false, &err)
				if err != nil {
					t.Fatal(err)
				}
			}
			defer releaseLead()

			var competing bool
			batch := context.WithValue(ctx, competingPublicationKey{}, &competing)
			follow, followStage, err := writer.openRuntimeMutationSnapshot(batch, key.Tenant, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				var err error
				follow.finishRuntimeMutationSnapshot(ctx, followStage, false, &err)
				if err != nil {
					t.Error(err)
				}
			}()
			if follow.precedingStage != leadStage || followStage.Generation <= leadStage.Generation {
				t.Fatalf("follower missed the earlier pair on its root: %+v", follow.precedingStage)
			}

			switch outcome {
			case "published":
				backend.beforeHeadHint = func() {
					if _, err := lead.applyWithStage(ctx, []Mutation{{Key: "earlier-writer", Value: []byte("committed")}}, time.Time{}, nil, leadStage); err != nil {
						t.Fatal(err)
					}
				}
			case "released":
				backend.beforeHeadHint = releaseLead
			}
			started := time.Now()
			err = follow.awaitPriorTaskStage(ctx)
			if outcome == "published" {
				if !errors.Is(err, ErrHeadChanged) {
					t.Fatalf("follower did not replan after publication: %v", err)
				}
				next, nextStage, err := writer.openRuntimeMutationSnapshot(batch, key.Tenant, nil)
				if err != nil {
					t.Fatal(err)
				}
				next.finishRuntimeMutationSnapshot(ctx, nextStage, false, &err)
				if err != nil || next.precedingStage.ID != "" {
					t.Fatalf("pins on the old root blocked the new root: %+v (%v)", next.precedingStage, err)
				}
			} else if err != nil {
				t.Fatalf("bounded wait rejected a usable root: %v", err)
			}
			if outcome == "stalled" && time.Since(started) < taskStageAdmissionLimit {
				t.Fatal("follower did not wait for the stalled predecessor")
			}
			if backend.beforeHeadHint != nil {
				t.Fatal("the test did not exercise an observation during the wait")
			}
		})
	}
}
