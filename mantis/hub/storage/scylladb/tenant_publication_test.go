// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestScyllaPublicationRecoveryFencesLateBootstrapAndAllowsCollection(t *testing.T) {
	// given
	ctx := t.Context()
	db := newCollectionTestBackend()
	writer, restarted := &TenantStore{db: db}, &TenantStore{db: db}
	view, err := writer.Read(ctx, "team")
	if err != nil {
		t.Fatal(err)
	}
	db.failBeforeCAS = true
	if _, err := view.Apply(ctx, []Mutation{{Key: "task", Value: []byte("late")}}); !errors.Is(err, ErrCommitUnknown) {
		t.Fatalf("initial write was not uncertain: %v", err)
	}
	witnesses, err := restarted.ListTenantPublications(ctx, "team")
	if err != nil || len(witnesses) != 1 {
		t.Fatalf("restart cannot find unconfirmed publication: %+v %v", witnesses, err)
	}
	witness := witnesses[0]

	// when
	recovered, err := restarted.RecoverTenantPublication(ctx, witness.Pin)

	// then
	if err != nil || recovered.Outcome != "fenced" {
		t.Fatalf("unconfirmed write was not fenced: %+v %v", recovered, err)
	}
	if applied, err := db.compareHead(ctx, "team", witness.Before.head(), witness.After.head()); err != nil || applied {
		t.Fatalf("late head CAS got past recovery: %v %v", applied, err)
	}
	current, err := restarted.Read(ctx, "team")
	if err != nil || current.head.revision != 0 || current.head.epoch < 1 || current.head.root != "" {
		t.Fatalf("bootstrap recovery published task data: %+v %v", current.head, err)
	}
	if again, err := writer.RecoverTenantPublication(ctx, witness.Pin); err != nil || again != recovered {
		t.Fatalf("recovery did not replay its original receipt: %+v %v", again, err)
	}
	cutoff := time.Now().UTC().Add(-time.Minute).Truncate(time.Millisecond)
	key := memoryNodeKey{tenant: "team", ref: witness.After.Root}
	old := db.metadata[key]
	old.CreatedAt = cutoff.Add(-time.Second)
	db.metadata[key] = old
	fence, err := restarted.BeginTenantCollection(ctx, "team", "sweep", cutoff)
	if err != nil {
		t.Fatalf("fenced publication retained its stage pin: %v", err)
	}
	batch, err := restarted.CollectTenantNodes(ctx, fence, "retire-unpublished", 1)
	if err != nil || batch.Retired != 1 {
		t.Fatalf("unpublished nodes were not collected: %+v %v", batch, err)
	}
	if err := restarted.EndTenantCollection(ctx, fence); err != nil {
		t.Fatal(err)
	}
	newer, err := current.Apply(ctx, []Mutation{{Key: "task", Value: []byte("retry")}})
	if err != nil {
		t.Fatal(err)
	}
	assertNode(t, newer, "task", "retry", true)
}

func TestScyllaPublicationRecoveryPreservesAuthoritativeRoot(t *testing.T) {
	for _, action := range []struct {
		name    string
		outcome string
		value   string
	}{
		{"abort reply lost", publicationFenced, "review"},
		{"late original wins", publicationPublished, "approved"},
		{"newer write wins", publicationSuperseded, "reopened"},
	} {
		t.Run(action.name, func(t *testing.T) {
			// given
			ctx := t.Context()
			db := newProtectionTestBackend()
			a, b := &TenantStore{db: db}, &TenantStore{db: db}
			base, err := a.Read(ctx, "team")
			if err != nil {
				t.Fatal(err)
			}
			base, err = base.Apply(ctx, []Mutation{{Key: "task", Value: []byte("review")}})
			if err != nil {
				t.Fatal(err)
			}
			db.failBeforeCAS = true
			if _, err := base.Apply(ctx, []Mutation{{Key: "task", Value: []byte("approved")}}); !errors.Is(err, ErrCommitUnknown) {
				t.Fatalf("expected an uncertain write, got %v", err)
			}
			witnesses, err := b.ListTenantPublications(ctx, "team")
			if err != nil || len(witnesses) != 1 {
				t.Fatalf("expected one recoverable witness, got %+v %v", witnesses, err)
			}
			witness := witnesses[0]
			switch action.outcome {
			case publicationFenced:
				db.loseCASReply = true
			case publicationPublished:
				if applied, err := db.compareHead(ctx, "team", witness.Before.head(), witness.After.head()); err != nil || !applied {
					t.Fatalf("late CAS could not commit before recovery: %v %v", applied, err)
				}
			case publicationSuperseded:
				if _, err := base.Apply(ctx, []Mutation{{Key: "task", Value: []byte("reopened")}}); err != nil {
					t.Fatal(err)
				}
			}
			db.loseReply = true

			// when
			receipt, err := b.RecoverTenantPublication(ctx, witness.Pin)

			// then
			if err != nil || receipt.Outcome != action.outcome {
				t.Fatalf("unexpected recovery receipt: %+v %v", receipt, err)
			}
			current, err := a.Read(ctx, "team")
			if err != nil || !sameTenantHeadPosition(current.head, receipt.Head.head()) {
				t.Fatalf("receipt does not describe the observed head: %+v %v", current.head, err)
			}
			assertNode(t, current, "task", action.value, true)
			if replay, err := a.RecoverTenantPublication(ctx, witness.Pin); err != nil || replay != receipt {
				t.Fatalf("lost protection reply changed the receipt: %+v %v", replay, err)
			}
		})
	}
}

func TestScyllaPublicationRecoveryRefusesUnpreparedOrMismatchedPin(t *testing.T) {
	// given
	ctx := t.Context()
	store := &TenantStore{db: newProtectionTestBackend()}
	pin, err := store.acquireTenantPin(ctx, TenantPin{Tenant: "team", ID: "stage_legacy", Kind: tenantPinStage})
	if err != nil {
		t.Fatal(err)
	}
	mismatched := pin
	mismatched.Generation++

	// when
	_, noWitness := store.RecoverTenantPublication(ctx, pin)
	_, noMatch := store.RecoverTenantPublication(ctx, mismatched)
	release := store.ReleaseTenantPin(ctx, pin)

	// then
	if !errors.Is(noWitness, ErrPublicationNotPrepared) || !errors.Is(noMatch, ErrTenantPinChanged) || !errors.Is(release, ErrTenantPinChanged) {
		t.Fatalf("unproven stage removal: recovery %v, mismatched %v, direct release %v", noWitness, noMatch, release)
	}
	if _, err := store.BeginTenantCollection(ctx, "team", "sweep", time.Now().Add(-time.Minute)); !errors.Is(err, ErrTenantWritesInFlight) {
		t.Fatalf("unwitnessed writer lost its protection: %v", err)
	}
}

func TestScyllaPublicationRecoveryLetsFencedArchiveRestart(t *testing.T) {
	// given
	ctx := t.Context()
	source := &TenantStore{db: newMemoryTenantBackend()}
	view, err := source.Read(ctx, "team")
	if err != nil {
		t.Fatal(err)
	}
	view, err = view.Apply(ctx, []Mutation{{Key: "task", Value: []byte("archived")}})
	if err != nil {
		t.Fatal(err)
	}
	archive, err := view.ExportTenantArchive(ctx)
	if err != nil {
		t.Fatal(err)
	}
	db := newProtectionTestBackend()
	a, b := &TenantStore{db: db}, &TenantStore{db: db}
	db.failBeforeCAS = true
	if _, err := a.RestoreTenantArchive(ctx, archive); !errors.Is(err, ErrCommitUnknown) {
		t.Fatalf("expected uncertain restore, got %v", err)
	}
	witnesses, err := b.ListTenantPublications(ctx, "team")
	if err != nil || len(witnesses) != 1 {
		t.Fatalf("expected archive witness, got %+v %v", witnesses, err)
	}
	if receipt, err := b.RecoverTenantPublication(ctx, witnesses[0].Pin); err != nil || receipt.Outcome != publicationFenced {
		t.Fatalf("archive restore not fenced: %+v %v", receipt, err)
	}

	// when
	restored, err := b.RestoreTenantArchive(ctx, archive)

	// then
	if err != nil {
		t.Fatal(err)
	}
	assertNode(t, restored, "task", "archived", true)
	if read, err := a.RestoreTenantArchive(ctx, archive); err != nil || !sameTenantHeadPosition(read.head, restored.head) {
		t.Fatalf("restored archive did not replay: %+v %v", read.head, err)
	}
}

type witnessTimeoutBackend struct{ *protectionTestBackend }

func (db witnessTimeoutBackend) compareProtection(ctx context.Context, tenant string, before int64, after tenantProtectionState) (bool, error) {
	if len(after.Publications) != 0 {
		return false, errors.New("simulated timeout before saving publication witness")
	}
	return db.protectionTestBackend.compareProtection(ctx, tenant, before, after)
}

func TestScyllaPublicationTimeoutBeforeHeadCASCanReleaseStage(t *testing.T) {
	// given
	ctx := t.Context()
	db := witnessTimeoutBackend{newProtectionTestBackend()}
	store := &TenantStore{db: db}
	base, err := store.Read(ctx, "team")
	if err != nil {
		t.Fatal(err)
	}
	db.beforeCAS = func() { t.Fatal("authoritative head CAS sent without a durable witness") }

	// when
	_, err = base.Apply(ctx, []Mutation{{Key: "task", Value: []byte("review")}})

	// then
	if !errors.Is(err, ErrCommitUnknown) || !errors.Is(err, ErrPublicationNotPrepared) {
		t.Fatalf("expected preparation timeout, got %v", err)
	}
	if _, err := store.BeginTenantCollection(ctx, "team", "sweep", time.Now().Add(-time.Minute)); err != nil {
		t.Fatalf("a failed witness left a stage pin despite no head CAS: %v", err)
	}
}

func TestScyllaPublicationRecoveryKeepsProtectionUntilFenceIsConfirmed(t *testing.T) {
	// given
	ctx := t.Context()
	db := newProtectionTestBackend()
	a, b := &TenantStore{db: db}, &TenantStore{db: db}
	base, err := a.Read(ctx, "team")
	if err != nil {
		t.Fatal(err)
	}
	db.failBeforeCAS = true
	if _, err := base.Apply(ctx, []Mutation{{Key: "task", Value: []byte("draft")}}); !errors.Is(err, ErrCommitUnknown) {
		t.Fatalf("expected uncertain publish, got %v", err)
	}
	witnesses, err := b.ListTenantPublications(ctx, "team")
	if err != nil || len(witnesses) != 1 {
		t.Fatalf("expected one witness, got %+v %v", witnesses, err)
	}
	pin := witnesses[0].Pin
	crossTenant := pin
	crossTenant.Tenant = "other-team"
	if _, err := b.RecoverTenantPublication(ctx, crossTenant); !errors.Is(err, ErrTenantPinChanged) {
		t.Fatalf("recovery crossed tenant boundaries: %v", err)
	}
	db.failBeforeCAS = true

	// when
	receipt, err := b.RecoverTenantPublication(ctx, pin)

	// then
	if !errors.Is(err, ErrCommitUnknown) || receipt.Outcome != "" {
		t.Fatalf("unconfirmed fence reported recovery: %+v %v", receipt, err)
	}
	if _, err := a.BeginTenantCollection(ctx, "team", "sweep", time.Now().Add(-time.Minute)); !errors.Is(err, ErrTenantWritesInFlight) {
		t.Fatalf("unconfirmed fence released write protection: %v", err)
	}
	if final, err := a.RecoverTenantPublication(ctx, pin); err != nil || final.Outcome != publicationFenced {
		t.Fatalf("later recovery did not fence the publication: %+v %v", final, err)
	}
}

func TestScyllaPublicationRejectsCorruptProtectionState(t *testing.T) {
	for _, scenario := range []struct {
		name    string
		corrupt func(*tenantProtectionState, TenantPin)
	}{
		{"witness without a pin", func(state *tenantProtectionState, pin TenantPin) { delete(state.Pins, pin.ID) }},
		{"receipt reusing live generation", func(state *tenantProtectionState, pin TenantPin) {
			state.PublicationRecoveries = map[int64]TenantPublicationRecovery{pin.Generation: {Pin: pin, Outcome: publicationFenced}}
		}},
		{"receipt for unknown outcome", func(state *tenantProtectionState, pin TenantPin) {
			delete(state.Pins, pin.ID)
			delete(state.Publications, pin.ID)
			state.PublicationRecoveries = map[int64]TenantPublicationRecovery{pin.Generation: {
				Pin: pin, Outcome: "unknown", Head: TenantCommitPosition{StorageEpoch: 1, CommittedAt: time.Now().UTC()},
			}}
		}},
		{"published receipt with an empty head", func(state *tenantProtectionState, pin TenantPin) {
			delete(state.Pins, pin.ID)
			delete(state.Publications, pin.ID)
			state.PublicationRecoveries = map[int64]TenantPublicationRecovery{pin.Generation: {
				Pin: pin, Outcome: publicationPublished, Head: TenantCommitPosition{StorageEpoch: 1, CommittedAt: time.Now().UTC()},
			}}
		}},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			// given
			ctx := t.Context()
			db := newProtectionTestBackend()
			store := &TenantStore{db: db}
			base, err := store.Read(ctx, "team")
			if err != nil {
				t.Fatal(err)
			}
			db.failBeforeCAS = true
			if _, err := base.Apply(ctx, []Mutation{{Key: "task", Value: []byte("draft")}}); !errors.Is(err, ErrCommitUnknown) {
				t.Fatalf("expected uncertain publish, got %v", err)
			}
			witnesses, err := store.ListTenantPublications(ctx, "team")
			if err != nil || len(witnesses) != 1 {
				t.Fatalf("expected one witness, got %+v %v", witnesses, err)
			}
			state, err := db.readProtection(ctx, "team")
			if err != nil {
				t.Fatal(err)
			}
			pin := witnesses[0].Pin
			scenario.corrupt(&state, pin)
			state.Revision++
			if applied, err := db.compareProtection(ctx, "team", state.Revision-1, state); err != nil || !applied {
				t.Fatalf("could not install corrupt fixture: %v %v", applied, err)
			}

			// when
			_, listErr := store.ListTenantPublications(ctx, "team")
			_, recoverErr := store.RecoverTenantPublication(ctx, pin)
			_, collectErr := store.BeginTenantCollection(ctx, "team", "sweep", time.Now().Add(-time.Minute))

			// then
			if !errors.Is(listErr, ErrNodeIntegrity) || !errors.Is(recoverErr, ErrNodeIntegrity) || !errors.Is(collectErr, ErrNodeIntegrity) {
				t.Fatalf("corrupt journal accepted: list %v, recover %v, collect %v", listErr, recoverErr, collectErr)
			}
		})
	}
}

type recoveryReadFaultBackend struct {
	*protectionTestBackend
	fault error
}

func (db *recoveryReadFaultBackend) readHead(ctx context.Context, tenant string) (tenantHead, error) {
	if db.fault != nil {
		return tenantHead{}, db.fault
	}
	return db.protectionTestBackend.readHead(ctx, tenant)
}

func TestScyllaPublicationRecoveryRejectsUnreliablePredecessor(t *testing.T) {
	connectionLost := errors.New("simulated serial read failure")
	for _, scenario := range []struct {
		name string
		err  error
	}{
		{"head unreadable", connectionLost},
		{"same position carries different time", ErrNodeIntegrity},
		{"same generation points to different root", ErrNodeIntegrity},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			// given
			ctx := t.Context()
			db := &recoveryReadFaultBackend{protectionTestBackend: newProtectionTestBackend()}
			a, b := &TenantStore{db: db}, &TenantStore{db: db}
			view, err := a.Read(ctx, "team")
			if err != nil {
				t.Fatal(err)
			}
			view, err = view.Apply(ctx, []Mutation{{Key: "task", Value: []byte("review")}})
			if err != nil {
				t.Fatal(err)
			}
			db.failBeforeCAS = true
			if _, err := view.Apply(ctx, []Mutation{{Key: "task", Value: []byte("approved")}}); !errors.Is(err, ErrCommitUnknown) {
				t.Fatalf("expected uncertain publication, got %v", err)
			}
			witnesses, err := b.ListTenantPublications(ctx, "team")
			if err != nil || len(witnesses) != 1 {
				t.Fatalf("expected one witness, got %+v %v", witnesses, err)
			}
			expected := witnesses[0].Before.head()
			observed := expected
			switch scenario.name {
			case "head unreadable":
				db.fault = connectionLost
			case "same position carries different time":
				observed.committedAt = observed.committedAt.Add(time.Second)
			case "same generation points to different root":
				observed.root = witnesses[0].After.Root
			}
			db.heads["team"] = observed
			db.beforeCAS = func() { t.Fatal("issued a recovery CAS for an unreliable head") }

			// when
			receipt, err := b.RecoverTenantPublication(ctx, witnesses[0].Pin)

			// then
			if !errors.Is(err, scenario.err) || receipt.Outcome != "" {
				t.Fatalf("recovery trusted an unreliable head: %+v %v", receipt, err)
			}
			db.fault = nil
			db.heads["team"] = expected
			if _, err := a.BeginTenantCollection(ctx, "team", "sweep", time.Now().Add(-time.Minute)); !errors.Is(err, ErrTenantWritesInFlight) {
				t.Fatalf("recovery released protection without proof: %v", err)
			}
		})
	}
}

type pausedStagingBackend struct {
	*collectionTestBackend
	beforeInsert func()
}

func (db *pausedStagingBackend) insertNode(ctx context.Context, tenant, ref string, body []byte) error {
	if db.beforeInsert != nil {
		check := db.beforeInsert
		db.beforeInsert = nil
		check()
	}
	return db.collectionTestBackend.insertNode(ctx, tenant, ref, body)
}

func TestScyllaRecoversInterruptedStagingWithoutAllowingLatePublication(t *testing.T) {
	// given
	ctx := t.Context()
	db := &pausedStagingBackend{collectionTestBackend: newCollectionTestBackend()}
	writer, restarted := &TenantStore{db: db}, &TenantStore{db: db}
	base, err := writer.Read(ctx, "team")
	if err != nil {
		t.Fatal(err)
	}
	var pin TenantPin
	var receipt TenantPublicationRecovery
	db.beforeInsert = func() {
		stages, err := restarted.ListTenantPublicationStages(ctx, "team")
		if err != nil || len(stages) != 1 || stages[0].State != "staging" || stages[0].Publication != nil {
			t.Fatalf("expected one writer still staging: %+v %v", stages, err)
		}
		pin = stages[0].Pin
		if _, err := restarted.RecoverTenantPublicationByID(ctx, "team", pin.ID, pin.Generation+1); !errors.Is(err, ErrTenantPinChanged) {
			t.Fatalf("wrong generation recovered a stage: %v", err)
		}
		db.loseReply = true
		receipt, err = restarted.RecoverTenantPublicationByID(ctx, "team", pin.ID, pin.Generation)
		if err != nil || receipt.Outcome != "aborted-before-publication" {
			t.Fatalf("restart could not cancel staging: %+v %v", receipt, err)
		}
		fence, err := restarted.BeginTenantCollection(ctx, "team", "sweep", time.Now().Add(-time.Minute))
		if err != nil {
			t.Fatalf("aborted staging still blocks collection: %v", err)
		}
		if err := restarted.EndTenantCollection(ctx, fence); err != nil {
			t.Fatal(err)
		}
	}
	db.beforeCAS = func() { t.Fatal("a stage cancelled before publication sent an authoritative head CAS") }

	// when
	_, err = base.Apply(ctx, []Mutation{{Key: "task", Value: []byte("interrupted")}})

	// then
	if !errors.Is(err, ErrTenantPinChanged) {
		t.Fatalf("cancelled writer continued to publish: %v", err)
	}
	if replay, err := writer.RecoverTenantPublicationByID(ctx, "team", pin.ID, pin.Generation); err != nil || replay != receipt {
		t.Fatalf("staging recovery did not replay its durable receipt: %+v %v", replay, err)
	}
	view, err := restarted.Read(ctx, "team")
	if err != nil || view.head != (tenantHead{}) {
		t.Fatalf("staging recovery changed the head: %+v %v", view.head, err)
	}
}

type preparingDuringRecoveryBackend struct {
	*protectionTestBackend
	prepare func()
}

func (db *preparingDuringRecoveryBackend) compareProtection(ctx context.Context, tenant string, before int64, after tenantProtectionState) (bool, error) {
	if db.prepare != nil {
		for _, receipt := range after.PublicationRecoveries {
			if receipt.Outcome == publicationAborted {
				prepare := db.prepare
				db.prepare = nil
				prepare()
				break
			}
		}
	}
	return db.protectionTestBackend.compareProtection(ctx, tenant, before, after)
}

func TestScyllaStageRecoveryCannotAbortAfterPreparationWins(t *testing.T) {
	// given
	ctx := t.Context()
	db := &preparingDuringRecoveryBackend{protectionTestBackend: newProtectionTestBackend()}
	writer, restarted := &TenantStore{db: db}, &TenantStore{db: db}
	pin, err := writer.holdTenantWrite(ctx, "team")
	if err != nil {
		t.Fatal(err)
	}
	legacy, err := writer.acquireTenantPin(ctx, TenantPin{Tenant: "team", ID: "old-stage", Kind: tenantPinStage})
	if err != nil {
		t.Fatal(err)
	}
	stages, err := restarted.ListTenantPublicationStages(ctx, "team")
	if err != nil || len(stages) != 2 || stages[0].Pin != legacy || stages[0].State != "legacy-unprepared" {
		t.Fatalf("list hid the legacy stage: %+v %v", stages, err)
	}
	prior := tenantHead{}
	proposal := tenantHead{revision: 1, epoch: 1, committedAt: time.Now().UTC().Truncate(time.Millisecond)}
	db.prepare = func() {
		if err := writer.prepareTenantPublication(ctx, pin, prior, proposal); err != nil {
			t.Fatal(err)
		}
	}

	// when
	receipt, err := restarted.RecoverTenantPublicationByID(ctx, "team", pin.ID, pin.Generation)

	// then
	if !errors.Is(err, ErrHeadChanged) || receipt.Outcome != "" {
		t.Fatalf("retirement reported a result after losing to preparation: %+v %v", receipt, err)
	}
	stages, err = restarted.ListTenantPublicationStages(ctx, "team")
	if err != nil || len(stages) != 2 || stages[1].Pin != pin || stages[1].State != "prepared" || stages[1].Publication == nil {
		t.Fatalf("stage was discarded after preparation: %+v %v", stages, err)
	}
	if receipt, err := restarted.RecoverTenantPublicationByID(ctx, "team", pin.ID, pin.Generation); err != nil || receipt.Outcome != publicationFenced {
		t.Fatalf("prepared stage was not fenced on retry: %+v %v", receipt, err)
	}
	if applied, err := db.compareHead(ctx, "team", prior, proposal); err != nil || applied {
		t.Fatalf("late publish got past the fence: %v %v", applied, err)
	}
	if _, err := restarted.RecoverTenantPublicationByID(ctx, "team", legacy.ID, legacy.Generation); !errors.Is(err, ErrPublicationNotPrepared) {
		t.Fatalf("legacy stage could be retired without proof: %v", err)
	}
}

func TestScyllaPublicationObservesACompetingStage(t *testing.T) {
	for _, scenario := range []struct {
		name string
		peer bool
	}{{"one writer", false}, {"two writers", true}} {
		t.Run(scenario.name, func(t *testing.T) {
			store := &TenantStore{db: newProtectionTestBackend()}
			var competing bool
			ctx := context.WithValue(t.Context(), competingPublicationKey{}, &competing)
			if scenario.peer {
				if _, err := store.holdTenantWrite(ctx, "team"); err != nil {
					t.Fatal(err)
				}
			}
			view, err := store.Read(ctx, "team")
			if err != nil {
				t.Fatal(err)
			}
			if _, err := view.Apply(ctx, []Mutation{{Key: "task", Value: []byte("created")}}); err != nil {
				t.Fatal(err)
			}
			if competing != scenario.peer {
				t.Fatalf("competing stage observed = %t, want %t", competing, scenario.peer)
			}
		})
	}
}
