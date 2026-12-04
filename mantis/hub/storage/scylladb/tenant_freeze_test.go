// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestScyllaFrozenTenantAllowsReadAndVerifiableBackupAcrossRestart(t *testing.T) {
	// given
	ctx := t.Context()
	db := newCollectionTestBackend()
	a, b := &TenantStore{db: db}, &TenantStore{db: db}
	blank, err := a.Read(ctx, "team")
	if err != nil {
		t.Fatal(err)
	}
	baseline, err := blank.Apply(ctx, []Mutation{{Key: "task", Value: []byte("ready")}})
	if err != nil {
		t.Fatal(err)
	}

	// when
	db.loseReply = true
	freeze, err := a.BeginTenantWriteFreeze(ctx, "team", "backup")
	if err != nil {
		t.Fatalf("could not confirm tenant freeze after lost reply: %v", err)
	}

	// then
	if replay, err := b.BeginTenantWriteFreeze(ctx, "team", "backup"); err != nil || replay != freeze {
		t.Fatalf("restarted instance did not recover the original freeze: %+v %v", replay, err)
	}
	reported, err := b.CurrentTenantWriteFreeze(ctx, "team")
	if err != nil || reported == nil || *reported != freeze {
		t.Fatalf("operator lookup did not recover the active freeze: %+v %v", reported, err)
	}
	view, err := b.OpenSnapshot(ctx, "team")
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := view.Close(ctx); err != nil {
			t.Error(err)
		}
	}()
	assertNode(t, view, "task", "ready", true)
	if _, err := baseline.Apply(ctx, []Mutation{{Key: "task", Value: []byte("changed")}}); !errors.Is(err, ErrTenantWriteFrozen) {
		t.Fatalf("write crossed the freeze: %v", err)
	}
	if _, err := b.BeginTenantCollection(ctx, "team", "sweep", time.Now().Add(-time.Minute)); !errors.Is(err, ErrTenantWriteFrozen) {
		t.Fatalf("collection started during backup: %v", err)
	}
	archive, err := b.ExportFrozenTenantArchive(ctx, freeze)
	if err != nil || archive.Root != baseline.head.root || archive.Revision != baseline.head.revision {
		t.Fatalf("backup did not preserve the frozen root: %+v %v", archive, err)
	}
	destination := &TenantStore{db: newProtectionTestBackend()}
	restored, err := destination.RestoreTenantArchive(ctx, archive)
	if err != nil {
		t.Fatal(err)
	}
	assertNode(t, restored, "task", "ready", true)
	db.loseReply = true
	if err := b.EndTenantWriteFreezeByID(ctx, freeze.Tenant, freeze.ID, freeze.Generation); err != nil {
		t.Fatal(err)
	}
	reported, err = b.CurrentTenantWriteFreeze(ctx, "team")
	if err != nil || reported != nil {
		t.Fatalf("an ended freeze was still reported: %+v %v", reported, err)
	}
	if _, err := a.ExportFrozenTenantArchive(ctx, freeze); !errors.Is(err, ErrTenantWriteFreezeLost) {
		t.Fatalf("thawed freeze could still export: %v", err)
	}
	next, err := baseline.Apply(ctx, []Mutation{{Key: "task", Value: []byte("resumed")}})
	if err != nil {
		t.Fatal(err)
	}
	assertNode(t, next, "task", "resumed", true)
}

type freezeWitnessTimeoutBackend struct {
	*protectionTestBackend
	loseWitnessReply, loseRead bool
}

func (db *freezeWitnessTimeoutBackend) readProtection(ctx context.Context, tenant string) (tenantProtectionState, error) {
	if db.loseRead {
		db.loseRead = false
		return tenantProtectionState{}, errors.New("simulated witness reconciliation unavailable")
	}
	return db.protectionTestBackend.readProtection(ctx, tenant)
}

func (db *freezeWitnessTimeoutBackend) compareProtection(ctx context.Context, tenant string, before int64, after tenantProtectionState) (bool, error) {
	applied, err := db.protectionTestBackend.compareProtection(ctx, tenant, before, after)
	if applied && db.loseWitnessReply && len(after.Publications) == 1 {
		db.loseWitnessReply = false
		db.loseRead = true
		return false, errors.New("simulated lost durable witness reply")
	}
	return applied, err
}

func TestScyllaFreezeWaitsForDurableWitnessAfterWriterLosesItsReply(t *testing.T) {
	// given
	ctx := t.Context()
	db := &freezeWitnessTimeoutBackend{protectionTestBackend: newProtectionTestBackend(), loseWitnessReply: true}
	writer, backup := &TenantStore{db: db}, &TenantStore{db: db}
	view, err := writer.Read(ctx, "team")
	if err != nil {
		t.Fatal(err)
	}
	db.beforeCAS = func() { t.Fatal("writer sent a head CAS without confirming its witness") }
	if _, err := view.Apply(ctx, []Mutation{{Key: "task", Value: []byte("staged")}}); !errors.Is(err, ErrCommitUnknown) {
		t.Fatalf("expected an unresolved witness response, got %v", err)
	}

	// when
	_, err = backup.BeginTenantWriteFreeze(ctx, "team", "archive")

	// then
	if !errors.Is(err, ErrTenantWritesInFlight) {
		t.Fatalf("freeze started while a peer could still recover the witness: %v", err)
	}
	witnesses, err := backup.ListTenantPublications(ctx, "team")
	if err != nil || len(witnesses) != 1 {
		t.Fatalf("durable witness was erased after a lost response: %+v %v", witnesses, err)
	}
	db.beforeCAS = nil
	receipt, err := backup.RecoverTenantPublication(ctx, witnesses[0].Pin)
	if err != nil || receipt.Outcome != publicationFenced {
		t.Fatalf("peer could not resolve the witness: %+v %v", receipt, err)
	}
	if _, err := backup.BeginTenantWriteFreeze(ctx, "team", "archive"); err != nil {
		t.Fatalf("settled stage still blocked freezing: %v", err)
	}
}

type freezeReadRaceBackend struct {
	*protectionTestBackend
	onReadNode func()
}

func (db *freezeReadRaceBackend) readNode(ctx context.Context, tenant, ref string) ([]byte, error) {
	if db.onReadNode != nil {
		callback := db.onReadNode
		db.onReadNode = nil
		callback()
	}
	return db.protectionTestBackend.readNode(ctx, tenant, ref)
}

func TestScyllaFrozenArchiveRejectsThawAndRefreezeDuringRead(t *testing.T) {
	// given
	ctx := t.Context()
	db := &freezeReadRaceBackend{protectionTestBackend: newProtectionTestBackend()}
	archiver, peer := &TenantStore{db: db}, &TenantStore{db: db}
	view, err := peer.Read(ctx, "team")
	if err != nil {
		t.Fatal(err)
	}
	view, err = view.Apply(ctx, []Mutation{{Key: "task", Value: []byte("frozen")}})
	if err != nil {
		t.Fatal(err)
	}
	first, err := archiver.BeginTenantWriteFreeze(ctx, "team", "backup")
	if err != nil {
		t.Fatal(err)
	}
	var successor TenantPin
	db.onReadNode = func() {
		if err := peer.EndTenantWriteFreeze(ctx, first); err != nil {
			t.Fatal(err)
		}
		if _, err := view.Apply(ctx, []Mutation{{Key: "task", Value: []byte("after thaw")}}); err != nil {
			t.Fatal(err)
		}
		successor, err = peer.BeginTenantWriteFreeze(ctx, "team", "backup")
		if err != nil {
			t.Fatal(err)
		}
	}

	// when
	archive, err := archiver.ExportFrozenTenantArchive(ctx, first)

	// then
	if !errors.Is(err, ErrTenantWriteFreezeLost) || archive.ManifestSHA256 != "" {
		t.Fatalf("archive escaped a stale freeze: %+v %v", archive, err)
	}
	if err := archiver.EndTenantWriteFreeze(ctx, first); !errors.Is(err, ErrTenantWriteFreezeLost) {
		t.Fatalf("stale token could end the replacement freeze: %v", err)
	}
	status, err := archiver.ExportFrozenTenantArchive(ctx, successor)
	if err != nil || status.Revision != view.head.revision+1 {
		t.Fatalf("replacement freeze did not preserve its own revision: %+v %v", status, err)
	}
}

func TestScyllaFreezeExcludesOnlyItsTenantAndRejectsCollectionConflict(t *testing.T) {
	// given
	ctx := t.Context()
	db := newCollectionTestBackend()
	a, b := &TenantStore{db: db}, &TenantStore{db: db}
	collection, err := a.BeginTenantCollection(ctx, "team-a", "sweep", time.Now().Add(-time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := b.BeginTenantWriteFreeze(ctx, "team-a", "backup"); !errors.Is(err, ErrCollectionActive) {
		t.Fatalf("freeze could start while collection owned the tenant: %v", err)
	}
	if err := a.EndTenantCollection(ctx, collection); err != nil {
		t.Fatal(err)
	}
	freeze, err := b.BeginTenantWriteFreeze(ctx, "team-a", "backup")
	if err != nil {
		t.Fatal(err)
	}
	other, err := a.Read(ctx, "team-b")
	if err != nil {
		t.Fatal(err)
	}

	// when
	published, err := other.Apply(ctx, []Mutation{{Key: "task", Value: []byte("independent")}})

	// then
	if err != nil {
		t.Fatal(err)
	}
	assertNode(t, published, "task", "independent", true)
	forged := freeze
	forged.Tenant = "team-b"
	if _, err := a.ExportFrozenTenantArchive(ctx, forged); !errors.Is(err, ErrTenantWriteFreezeLost) {
		t.Fatalf("freeze could export another tenant: %v", err)
	}
	if err := b.ReleaseTenantPin(ctx, freeze); !errors.Is(err, ErrTenantPinChanged) {
		t.Fatalf("ordinary pin release could end a write freeze: %v", err)
	}
	if _, err := a.BeginTenantWriteFreeze(ctx, "team-a", "different-backup"); !errors.Is(err, ErrTenantWriteFrozen) {
		t.Fatalf("second freeze acquired the same tenant: %v", err)
	}
}

func TestScyllaFrozenArchiveFailsClosedWhenGraphOrFreezeCannotBeRead(t *testing.T) {
	// given
	ctx := t.Context()
	db := &freezeWitnessTimeoutBackend{protectionTestBackend: newProtectionTestBackend()}
	store := &TenantStore{db: db}
	view, err := store.Read(ctx, "team")
	if err != nil {
		t.Fatal(err)
	}
	view, err = view.Apply(ctx, []Mutation{{Key: "task", Value: []byte("ready")}})
	if err != nil {
		t.Fatal(err)
	}
	keep, err := view.PinTenantSnapshot(ctx, "read-pin", TenantPinSnapshot)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.BeginTenantWriteFreeze(ctx, "team", keep.ID); !errors.Is(err, ErrTenantPinChanged) {
		t.Fatalf("freeze overwrote a read pin: %v", err)
	}
	freeze, err := store.BeginTenantWriteFreeze(ctx, "team", "backup")
	if err != nil {
		t.Fatal(err)
	}

	// when
	db.loseRead = true
	unproven, unreadable := store.ExportFrozenTenantArchive(ctx, freeze)
	db.hideNodes = true
	corrupt, missing := store.ExportFrozenTenantArchive(ctx, freeze)

	// then
	if unreadable == nil || unproven.ManifestSHA256 != "" {
		t.Fatalf("export succeeded without a readable freeze: %+v %v", unproven, unreadable)
	}
	if !errors.Is(missing, ErrNodeIntegrity) || corrupt.ManifestSHA256 != "" {
		t.Fatalf("export succeeded with missing nodes: %+v %v", corrupt, missing)
	}
	if _, err := view.Apply(ctx, []Mutation{{Key: "task", Value: []byte("changed")}}); !errors.Is(err, ErrTenantWriteFrozen) {
		t.Fatalf("failed export thawed the tenant: %v", err)
	}
	for range 2 {
		if err := store.EndTenantWriteFreeze(ctx, freeze); err != nil {
			t.Fatalf("thaw was not idempotent: %v", err)
		}
	}
	if err := store.ReleaseTenantPin(ctx, keep); err != nil {
		t.Fatal(err)
	}
}
