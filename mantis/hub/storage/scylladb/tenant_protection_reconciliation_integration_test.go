//go:build scylladb_integration

// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"errors"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

type protectionReplyFixture struct {
	*cqlCatalog
	failBefore  bool
	afterCommit func()
}

func TestLiveScyllaTenantReconcilesMaintenanceProtectionReplies(t *testing.T) {
	catalog, writer, peer := liveRuntimeRaceStores(t)
	project, _ := setupRuntimeFixture(t, writer)
	ctx := t.Context()
	tenant := project.Tenant
	faults := &protectionReplyFixture{cqlCatalog: catalog.cqlCatalog}
	writer.db = faults
	waitForFixtureReplicaStop(t)

	t.Run("replaced snapshot pin", func(t *testing.T) {
		const id = "replaceable-snapshot-pin"
		view, err := writer.Read(ctx, tenant)
		if err != nil {
			t.Fatal(err)
		}
		peerView, err := peer.Read(ctx, tenant)
		if err != nil {
			t.Fatal(err)
		}
		var replacement TenantPin
		faults.afterCommit = func() {
			original, err := peerView.PinTenantSnapshot(ctx, id, TenantPinBackup)
			if err != nil {
				t.Fatal(err)
			}
			if err := peer.ReleaseTenantPin(ctx, original); err != nil {
				t.Fatal(err)
			}
			replacement, err = peerView.PinTenantSnapshot(ctx, id, TenantPinBackup)
			if err != nil || replacement.Root != original.Root || replacement.Generation <= original.Generation {
				t.Fatalf("peer did not pin the same root in a new generation: %v", err)
			}
			if err := peer.ReleaseTenantPin(ctx, original); !errors.Is(err, ErrTenantPinChanged) {
				t.Fatalf("the original pin could release the replacement: %v", err)
			}
		}
		unconfirmed, err := view.PinTenantSnapshot(ctx, id, TenantPinBackup)
		if !errors.Is(err, ErrCommitUnknown) || unconfirmed != (TenantPin{}) {
			t.Errorf("expected an unknown pin acquisition, got generation %d and %v", unconfirmed.Generation, err)
		}
		replay, err := peerView.PinTenantSnapshot(ctx, id, TenantPinBackup)
		if err != nil || faults.afterCommit != nil || replacement.Generation == 0 || replay != replacement {
			t.Fatalf("reconciliation did not preserve the replacement pin: %v", err)
		}
		if err := peer.ReleaseTenantPin(ctx, replacement); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("replaced collection fence", func(t *testing.T) {
		const id = "replaceable-collection-fence"
		before := time.Now().Add(-2 * time.Hour)
		var replacement TenantCollectionFence
		faults.afterCommit = func() {
			original, err := peer.BeginTenantCollection(ctx, tenant, id, before)
			if err != nil {
				t.Fatal(err)
			}
			if err := peer.EndTenantCollection(ctx, original); err != nil {
				t.Fatal(err)
			}
			replacement, err = peer.BeginTenantCollection(ctx, tenant, id, before)
			if err != nil || replacement.Generation <= original.Generation || !replacement.Before.Equal(original.Before) {
				t.Fatalf("peer did not reserve a new collection generation: %v", err)
			}
			if err := peer.EndTenantCollection(ctx, original); !errors.Is(err, ErrCollectionFenceLost) {
				t.Fatalf("the original fence could end the replacement: %v", err)
			}
		}
		unconfirmed, err := writer.BeginTenantCollection(ctx, tenant, id, before)
		if !errors.Is(err, ErrCommitUnknown) || unconfirmed.Generation != 0 {
			t.Errorf("expected an unknown collection start, got generation %d and %v", unconfirmed.Generation, err)
		}
		if _, err := peer.CreateRuntimeTasks(ctx, taskBatch(project, testOwnerBearer, "while-collecting")); !errors.Is(err, ErrCollectionActive) {
			t.Fatalf("runtime writes crossed the replacement collection fence: %v", err)
		}
		replay, err := peer.BeginTenantCollection(ctx, tenant, id, before)
		if err != nil || faults.afterCommit != nil || replacement.Generation == 0 || !sameTenantCollection(replay, &replacement) {
			t.Fatalf("reconciliation did not preserve the replacement fence: %v", err)
		}
		if err := peer.EndTenantCollection(ctx, replacement); err != nil {
			t.Fatal(err)
		}
	})
}

func (db *protectionReplyFixture) compareProtection(ctx context.Context, tenant string, before int64, after tenantProtectionState) (bool, error) {
	if db.failBefore {
		db.failBefore = false
		return false, context.DeadlineExceeded
	}
	applied, err := db.cqlCatalog.compareProtection(ctx, tenant, before, after)
	if applied && err == nil && db.afterCommit != nil {
		interrupt := db.afterCommit
		db.afterCommit = nil
		interrupt()
		return false, context.DeadlineExceeded
	}
	return applied, err
}

func TestLiveScyllaTenantReconcilesCutoverProtectionReplies(t *testing.T) {
	catalog, writer, peer := liveRuntimeRaceStores(t)
	project, _ := setupRuntimeFixture(t, writer)
	ctx := t.Context()
	tenant := project.Tenant
	faults := &protectionReplyFixture{cqlCatalog: catalog.cqlCatalog}
	writer.db = faults
	waitForFixtureReplicaStop(t)

	readFreeze := func(t *testing.T) *TenantPin {
		t.Helper()
		pin, err := peer.CurrentTenantWriteFreeze(ctx, tenant)
		if err != nil {
			t.Fatal(err)
		}
		return pin
	}
	expectUnknown := func(t *testing.T, err error) {
		t.Helper()
		if !errors.Is(err, ErrCommitUnknown) {
			t.Errorf("expected an unknown protection commit, got %v", err)
		}
	}
	var freeze TenantPin
	t.Run("freeze", func(t *testing.T) {
		faults.failBefore = true
		unconfirmed, err := writer.BeginTenantWriteFreeze(ctx, tenant, "original-freeze")
		expectUnknown(t, err)
		if unconfirmed != (TenantPin{}) || readFreeze(t) != nil {
			t.Fatal("an uncommitted freeze changed the source")
		}

		faults.afterCommit = func() {}
		freeze, err = writer.BeginTenantWriteFreeze(ctx, tenant, "original-freeze")
		persisted := readFreeze(t)
		if err != nil || faults.afterCommit != nil || persisted == nil || *persisted != freeze || !validTenantWriteFreeze(freeze) {
			t.Fatalf("did not recover the original freeze: %v", err)
		}
		replay, err := peer.BeginTenantWriteFreeze(ctx, tenant, freeze.ID)
		if err != nil || replay != freeze {
			t.Fatalf("freeze replay changed the generation: %v", err)
		}
		if _, err := peer.CreateRuntimeTasks(ctx, taskBatch(project, testOwnerBearer, "while-frozen")); !errors.Is(err, ErrTenantWriteFrozen) {
			t.Fatalf("a new task crossed the recovered freeze: %v", err)
		}
	})

	t.Run("thaw", func(t *testing.T) {
		faults.failBefore = true
		expectUnknown(t, writer.EndTenantWriteFreeze(ctx, freeze))
		if persisted := readFreeze(t); persisted == nil || *persisted != freeze {
			t.Fatal("an uncommitted thaw released the freeze")
		}

		cursor := liveProjectCursor(t, peer, project)
		faults.afterCommit = func() {
			if tasks, err := peer.CreateRuntimeTasks(ctx, taskBatch(project, testOwnerBearer, "after-thaw")); err != nil || len(tasks) != 1 {
				t.Fatalf("peer could not publish after the thaw: %v", err)
			}
		}
		if err := writer.EndTenantWriteFreeze(ctx, freeze); err != nil || faults.afterCommit != nil || readFreeze(t) != nil {
			t.Fatalf("did not confirm the thaw after the peer wrote: %v", err)
		}
		if err := peer.EndTenantWriteFreeze(ctx, freeze); err != nil || liveProjectCursor(t, peer, project) != cursor+1 {
			t.Fatalf("thaw replay did not preserve the peer's single event: %v", err)
		}
	})

	t.Run("caller canceled after commit", func(t *testing.T) {
		request, cancel := context.WithCancel(ctx)
		defer cancel()
		faults.afterCommit = cancel
		unconfirmed, err := writer.BeginTenantWriteFreeze(request, tenant, "canceled-request")
		expectUnknown(t, err)
		persisted := readFreeze(t)
		if unconfirmed != (TenantPin{}) || faults.afterCommit != nil || persisted == nil || persisted.ID != "canceled-request" {
			t.Fatal("the canceled call and the serial read did not report their distinct outcomes")
		}
		if err := peer.EndTenantWriteFreeze(ctx, *persisted); err != nil {
			t.Fatal(err)
		}
	})

	var replacement TenantPin
	t.Run("superseded freeze with the same operation", func(t *testing.T) {
		faults.afterCommit = func() {
			attempted := readFreeze(t)
			if attempted == nil {
				t.Fatal("the peer did not witness the attempted freeze")
			}
			if err := peer.EndTenantWriteFreeze(ctx, *attempted); err != nil {
				t.Fatal(err)
			}
			var err error
			replacement, err = peer.BeginTenantWriteFreeze(ctx, tenant, attempted.ID)
			if err != nil || replacement.Generation <= attempted.Generation {
				t.Fatalf("peer did not publish a new freeze generation: %v", err)
			}
		}
		unconfirmed, err := writer.BeginTenantWriteFreeze(ctx, tenant, "replaceable-freeze")
		expectUnknown(t, err)
		if unconfirmed != (TenantPin{}) {
			t.Errorf("the old request returned a replacement freeze at generation %d", unconfirmed.Generation)
		}
		if persisted := readFreeze(t); faults.afterCommit != nil || persisted == nil || *persisted != replacement {
			t.Fatal("reconciliation did not preserve the replacement")
		}
	})

	t.Run("seal", func(t *testing.T) {
		archive, err := peer.ExportFrozenTenantArchive(ctx, replacement)
		if err != nil {
			t.Fatal(err)
		}
		target := storage.ScyllaCutoverTarget{Tenant: tenant, TargetID: "verified-target", Root: archive.Root,
			ArchiveSHA256: archive.ManifestSHA256, Revision: archive.Revision, StorageEpoch: archive.StorageEpoch, CatalogVersion: archive.CatalogVersion}
		faults.failBefore = true
		unconfirmed, err := writer.SealTenantCutover(ctx, replacement, target)
		expectUnknown(t, err)
		stored, readErr := peer.CurrentTenantCutoverSeal(ctx, tenant)
		if unconfirmed != (storage.ScyllaCutoverSeal{}) || readErr != nil || stored != nil {
			t.Fatalf("an uncommitted seal recorded authority: %v", readErr)
		}
		if pin := readFreeze(t); pin == nil || *pin != replacement {
			t.Fatal("failed sealing did not preserve the original write fence")
		}

		faults.afterCommit = func() {}
		confirmed, err := writer.SealTenantCutover(ctx, replacement, target)
		persisted, readErr := peer.CurrentTenantCutoverSeal(ctx, tenant)
		if err != nil || faults.afterCommit != nil || readErr != nil || persisted == nil || confirmed != *persisted ||
			confirmed.Target != target || confirmed.FreezeGeneration != replacement.Generation {
			t.Fatalf("did not return the original persisted seal: %v, %v", err, readErr)
		}
		replay, err := peer.SealTenantCutover(ctx, replacement, target)
		if err != nil || replay != confirmed {
			t.Fatalf("a second session did not receive the same seal: %v", err)
		}
		otherTarget := target
		otherTarget.TargetID = "different-target"
		if _, err := peer.SealTenantCutover(ctx, replacement, otherTarget); !errors.Is(err, ErrTenantSourceSealed) {
			t.Fatalf("the seal allowed a second target: %v", err)
		}
		if err := peer.EndTenantWriteFreeze(ctx, replacement); !errors.Is(err, ErrTenantSourceSealed) {
			t.Fatalf("the sealed source could be thawed: %v", err)
		}
		if _, err := peer.CreateRuntimeTasks(ctx, taskBatch(project, testOwnerBearer, "after-seal")); !errors.Is(err, ErrTenantWriteFrozen) {
			t.Fatalf("a new task crossed the seal: %v", err)
		}
		view, err := peer.Read(ctx, tenant)
		if err != nil || view.head.root != archive.Root {
			t.Fatalf("sealed source no longer reads the archived root: %v", err)
		}
	})
}
