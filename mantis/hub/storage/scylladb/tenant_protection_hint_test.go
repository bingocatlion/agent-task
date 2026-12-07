// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

type protectionHintFixture struct {
	nativeMutationProtectionFixture
	hintReads   int
	serialReads int
	staleHint   *tenantProtectionState
}

func (db *protectionHintFixture) readProtection(ctx context.Context, tenant string) (tenantProtectionState, error) {
	db.serialReads++
	return db.protectionTestBackend.readProtection(ctx, tenant)
}

func (db *protectionHintFixture) readProtectionHint(ctx context.Context, tenant string) (tenantProtectionState, error) {
	db.hintReads++
	if db.staleHint != nil {
		state := *db.staleHint
		db.staleHint = nil
		return state, nil
	}
	return db.protectionTestBackend.readProtection(ctx, tenant)
}

func setupProtectionHintFixture(t *testing.T) (*TenantStore, *protectionHintFixture, storage.ProjectKey) {
	t.Helper()
	db := &protectionHintFixture{nativeMutationProtectionFixture: nativeMutationProtectionFixture{
		protectionTestBackend: newProtectionTestBackend(), group: t.Name(),
	}}
	store := &TenantStore{db: db}
	key, _ := setupRuntimeFixture(t, store)
	db.hintReads, db.serialReads = 0, 0
	return store, db, key
}

func TestScyllaProtectionHints_PublishAndRetireThroughRevisionCAS(t *testing.T) {
	// given
	store, db, key := setupProtectionHintFixture(t)
	ctx := t.Context()
	before, err := db.protectionTestBackend.readProtection(ctx, key.Tenant)
	if err != nil {
		t.Fatal(err)
	}

	// when
	view, stage, err := store.openRuntimeMutationSnapshot(ctx, key.Tenant, nil)
	if err != nil {
		t.Fatal(err)
	}
	const name = "protection-hint-check"
	committed, err := view.applyWithStage(ctx, []Mutation{{Key: name, Value: []byte("published")}}, time.Time{}, nil, stage)
	if err != nil {
		t.Fatal(err)
	}
	view.finishRuntimeMutationSnapshot(ctx, stage, false, &err)
	if err != nil {
		t.Fatal(err)
	}

	// then
	if db.hintReads != 3 || db.serialReads != 0 {
		t.Errorf("expected three CAS-backed hints and no serial protection reads, got %d hints and %d serial reads", db.hintReads, db.serialReads)
	}
	after, err := db.protectionTestBackend.readProtection(ctx, key.Tenant)
	if err != nil || after.Revision != before.Revision+3 || len(after.Pins) != 0 || len(after.Publications) != 0 {
		t.Fatalf("publication did not preserve the admission, witness and retirement transitions: %+v, %v", after, err)
	}
	value, found, err := committed.Get(ctx, name)
	if err != nil || !found || string(value) != "published" {
		t.Fatalf("publication did not advance the actual head: %q, %t, %v", value, found, err)
	}
}

func TestScyllaProtectionHints_ConfirmStaleRejectionsAndCASConflictsSerially(t *testing.T) {
	t.Run("closed collection in hint", func(t *testing.T) {
		store, db, key := setupProtectionHintFixture(t)
		ctx := t.Context()
		fence, err := store.BeginTenantCollection(ctx, key.Tenant, "closed-collection", time.Unix(1735689600, 0))
		if err != nil {
			t.Fatal(err)
		}
		old, err := db.protectionTestBackend.readProtection(ctx, key.Tenant)
		if err != nil {
			t.Fatal(err)
		}
		if err := store.EndTenantCollection(ctx, fence); err != nil {
			t.Fatal(err)
		}
		db.staleHint, db.serialReads = &old, 0
		view, stage, err := store.openRuntimeMutationSnapshot(ctx, key.Tenant, nil)
		if err != nil || stage.ID == "" || db.hintReads != 1 || db.serialReads != 1 {
			t.Fatalf("an expired collection from the hint blocked admission: %+v, %d/%d reads, %v", stage, db.hintReads, db.serialReads, err)
		}
		view.finishRuntimeMutationSnapshot(ctx, stage, false, &err)
		if err != nil {
			t.Fatal(err)
		}
	})
	t.Run("freeze committed after hint", func(t *testing.T) {
		store, db, key := setupProtectionHintFixture(t)
		ctx := t.Context()
		old, err := db.protectionTestBackend.readProtection(ctx, key.Tenant)
		if err != nil {
			t.Fatal(err)
		}
		freeze, err := store.BeginTenantWriteFreeze(ctx, key.Tenant, "frozen-writer")
		if err != nil {
			t.Fatal(err)
		}
		db.staleHint, db.serialReads = &old, 0
		view, stage, err := store.openRuntimeMutationSnapshot(ctx, key.Tenant, nil)
		if err != nil || stage.ID != "" || view.readScope.pin.ID == "" || db.hintReads != 1 || db.serialReads != 1 {
			t.Fatalf("stale protection hint bypassed the current freeze: %+v, %d/%d reads, %v", stage, db.hintReads, db.serialReads, err)
		}
		view.finishRuntimeMutationSnapshot(ctx, stage, false, &err)
		if err != nil {
			t.Fatal(err)
		}
		if err := store.EndTenantWriteFreeze(ctx, freeze); err != nil {
			t.Fatal(err)
		}
	})
}

func TestScyllaProtectionHints_ReconcileLostAdmissionAndStaleCleanupSerially(t *testing.T) {
	store, db, key := setupProtectionHintFixture(t)
	ctx := t.Context()
	old, err := db.protectionTestBackend.readProtection(ctx, key.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	db.loseReply = true
	view, stage, err := store.openRuntimeMutationSnapshot(ctx, key.Tenant, nil)
	if err != nil || stage.ID == "" || db.hintReads != 1 || db.serialReads != 1 {
		t.Fatalf("lost admission response was not confirmed serially: %+v, %d/%d reads, %v", stage, db.hintReads, db.serialReads, err)
	}
	db.staleHint = &old
	view.finishRuntimeMutationSnapshot(ctx, stage, false, &err)
	if err != nil || db.hintReads != 2 || db.serialReads != 2 {
		t.Fatalf("apparent no-op cleanup was not confirmed serially: %d/%d reads, %v", db.hintReads, db.serialReads, err)
	}
	after, err := db.protectionTestBackend.readProtection(ctx, key.Tenant)
	if err != nil || len(after.Pins) != 0 || len(after.Publications) != 0 {
		t.Fatalf("cleanup left durable protection behind: %+v, %v", after, err)
	}
}
