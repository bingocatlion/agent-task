//go:build scylladb_integration

// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"mantis.local/mantis/hub/storage"
)

func TestLiveScyllaTenantPreservesMatchingMetadataGraphReplacement(t *testing.T) {
	_, writer, peer := liveRuntimeStores(t)
	verifyKnowledgeRetentionPreservesReplacementWithMatchingMetadata(t, writer, peer)
}

func TestLiveScyllaTenantSafelyResumesLegacyKnowledgeRetention(t *testing.T) {
	_, writer, peer := liveRuntimeStores(t)
	verifyKnowledgeRetentionSafelyResumesLegacyJournal(t, writer, peer)
}

func TestLiveScyllaTenantReportsUncertainKnowledgeRetentionBeforeCQLCommit(t *testing.T) {
	// given
	faults, writer, peer := liveRuntimeRaceStores(t)
	key, _, _, blobs, _, _ := setupKnowledgeRetentionFixture(t, writer, peer)
	ctx := t.Context()
	in := knowledgeRetentionFixturePolicy(key)
	in.Apply = true
	work := reserveKnowledgeRetentionFixture(t, writer, key, in)
	cursor := liveProjectCursor(t, peer, key)
	object := work.Objects[0]
	path := filepath.Join(blobs.Directory, object.Repository, object.Name)

	// when
	faults.failBefore = context.DeadlineExceeded
	uncertain, err := writer.RetainRuntimeKnowledge(ctx, key, testOwnerBearer, in)
	var fault *storage.TaskClaimError
	if !errors.As(err, &fault) || fault.Code != "COMMIT_UNKNOWN" || uncertain != (storage.RuntimeKnowledgeRetentionResult{}) {
		t.Errorf("expected COMMIT_UNKNOWN before publishing the retention receipt: %+v (%v)", uncertain, err)
	}
	if liveProjectCursor(t, peer, key) != cursor {
		t.Fatal("unpublished settlement advanced the project cursor")
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("external graph was not removed before the interrupted settlement: %v", err)
	}
	view, err := peer.OpenSnapshot(ctx, key.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	pending, found, err := readKnowledgeRetentionWork(ctx, view, key, work.RequestID, work.Fingerprint)
	if err = errors.Join(err, view.Close(ctx)); err != nil || !found || pending.Operation != work.Operation {
		t.Fatalf("uncertain settlement did not retain the original batch: found=%t (%v)", found, err)
	}
	stages, err := peer.ListTenantPublicationStages(ctx, key.Tenant)
	if err != nil || len(stages) != 1 || stages[0].State != "prepared" {
		t.Fatalf("expected the exact uncertain settlement publication: %+v (%v)", stages, err)
	}
	pin := stages[0].Pin
	recovery, err := peer.RecoverTenantPublicationByID(ctx, pin.Tenant, pin.ID, pin.Generation)
	if err != nil || recovery.Outcome != publicationFenced {
		t.Fatalf("publication recovery did not fence the uncommitted result: %+v (%v)", recovery, err)
	}
	want := storage.RuntimeKnowledgeRetentionResult{FileVersions: 1, GraphObjects: 1}
	if retry, err := peer.RetainRuntimeKnowledge(ctx, key, testOwnerBearer, in); err != nil || retry != want {
		t.Fatalf("the recovered stage did not allow the original batch to settle: %+v (%v)", retry, err)
	}
	page, err := writer.ReadRuntimeProjectEvents(ctx, key, testOwnerBearer, cursor, true)
	if err != nil || len(page.Items) != 1 || page.Items[0].Kind != "knowledge_retention_applied" {
		t.Fatalf("expected exactly one completion after recovery: %+v (%v)", page, err)
	}
}

func TestLiveScyllaTenantRecoversOnlyPublishedKnowledgeRetentionPreparation(t *testing.T) {
	t.Run("committed preparation remains usable after a peer advances the root", func(t *testing.T) {
		faults, writer, peer := liveRuntimeRaceStores(t)
		key, ref, file, blobs, protected, orphans := setupKnowledgeRetentionFixture(t, writer, peer)
		ctx := t.Context()
		in := knowledgeRetentionFixturePolicy(key)
		in.Apply = true
		cursor := liveProjectCursor(t, peer, key)
		fingerprint, err := in.Fingerprint()
		if err != nil {
			t.Fatal(err)
		}
		var reservedPath string
		faults.interruptResult = func() error {
			view, err := peer.OpenSnapshot(ctx, key.Tenant)
			if err != nil {
				t.Fatal(err)
			}
			work, found, err := readKnowledgeRetentionWork(ctx, view, key, in.RequestID, fingerprint)
			if err = errors.Join(err, view.Close(ctx)); err != nil || !found || len(work.Objects) != 1 {
				t.Fatalf("expected one durably reserved graph: found=%t (%v)", found, err)
			}
			object := work.Objects[0]
			reservedPath = filepath.Join(blobs.Directory, object.Repository, object.Name)
			if _, err := os.Stat(reservedPath); err != nil {
				t.Fatalf("the graph disappeared before preparation recovery: %v", err)
			}
			if _, err := peer.CreateRuntimeTasks(ctx, taskBatch(key, testOwnerBearer, "after-retention-prepare")); err != nil {
				t.Fatal(err)
			}
			return context.DeadlineExceeded
		}
		got, err := writer.RetainRuntimeKnowledge(ctx, key, testOwnerBearer, in)
		want := storage.RuntimeKnowledgeRetentionResult{FileVersions: 1, GraphObjects: 1}
		if reservedPath == "" || err != nil || got != want {
			t.Errorf("did not resume the confirmed original preparation: %+v (%v)", got, err)
		}
		assertKnowledgeRetention(t, peer, key, ref, file, protected, orphans, in, reservedPath)
		stages, err := peer.ListTenantPublicationStages(ctx, key.Tenant)
		if err != nil || len(stages) != 0 {
			t.Fatalf("the original recovered publication still blocks collection: %+v (%v)", stages, err)
		}

		page, err := peer.ReadRuntimeProjectEvents(ctx, key, testOwnerBearer, cursor, true)
		if err != nil || len(page.Items) != 3 || page.Items[0].Kind != "knowledge_retention_prepared" ||
			page.Items[1].Kind != "task_created" || page.Items[2].Kind != "knowledge_retention_applied" {
			t.Fatalf("wrong order or duplicate retention events: %+v (%v)", page, err)
		}
	})

	t.Run("uncommitted preparation preserves data and cursors", func(t *testing.T) {
		faults, writer, peer := liveRuntimeRaceStores(t)
		key, _, file, _, protected, orphans := setupKnowledgeRetentionFixture(t, writer, peer)
		ctx := t.Context()
		in := knowledgeRetentionFixturePolicy(key)
		in.Apply = true
		cursor := liveProjectCursor(t, peer, key)
		faults.failBefore = context.DeadlineExceeded
		uncertain, err := writer.RetainRuntimeKnowledge(ctx, key, testOwnerBearer, in)
		assertRuntimeFault(t, err, "COMMIT_UNKNOWN")
		if uncertain != (storage.RuntimeKnowledgeRetentionResult{}) || liveProjectCursor(t, peer, key) != cursor {
			t.Fatalf("uncommitted preparation changed the cursor or returned success: %+v", uncertain)
		}
		file.Version = 1
		if value, err := peer.ReadRuntimeMemory(ctx, key, testOwnerBearer, file.Address()); err != nil || value.Version != 1 {
			t.Fatalf("uncommitted preparation removed a file revision: %+v (%v)", value, err)
		}
		for _, path := range append(orphans, protected) {
			if _, err := os.Stat(path); err != nil {
				t.Fatalf("uncommitted preparation removed a graph object: %v", err)
			}
		}
		view, err := peer.OpenSnapshot(ctx, key.Tenant)
		if err != nil {
			t.Fatal(err)
		}
		_, found, err := record[knowledgeRetentionWork](ctx, view, knowledgeRetentionKey(key.Project))
		if err = errors.Join(err, view.Close(ctx)); err != nil || found {
			t.Fatalf("uncommitted preparation published a journal: found=%t (%v)", found, err)
		}
		stages, err := peer.ListTenantPublicationStages(ctx, key.Tenant)
		if err != nil || len(stages) != 1 || stages[0].State != "prepared" {
			t.Fatalf("unconfirmed publication must retain its exact recovery witness: %+v (%v)", stages, err)
		}
	})
}

func TestLiveScyllaTenantReconcilesKnowledgeRetentionAfterLostCQLReply(t *testing.T) {
	// given
	faults, writer, peer := liveRuntimeRaceStores(t)
	key, _, _, _, _, _ := setupKnowledgeRetentionFixture(t, writer, peer)
	ctx := t.Context()
	in := knowledgeRetentionFixturePolicy(key)
	in.Apply = true
	reserveKnowledgeRetentionFixture(t, writer, key, in)
	cursor := liveProjectCursor(t, peer, key)

	// when
	interrupted := false
	faults.interruptResult = func() error {
		interrupted = true
		if _, err := peer.CreateRuntimeTasks(ctx, taskBatch(key, testOwnerBearer, "after-knowledge-retention")); err != nil {
			t.Fatal(err)
		}
		return context.DeadlineExceeded
	}
	got, err := writer.RetainRuntimeKnowledge(ctx, key, testOwnerBearer, in)

	// then
	want := storage.RuntimeKnowledgeRetentionResult{FileVersions: 1, GraphObjects: 1}
	if !interrupted || err != nil || got != want {
		t.Fatalf("did not reconcile the committed retention receipt in the newer root: %+v (%v)", got, err)
	}
	if replay, err := peer.RetainRuntimeKnowledge(ctx, key, testOwnerBearer, in); err != nil || replay != want {
		t.Fatalf("peer did not replay the original settlement: %+v (%v)", replay, err)
	}
	page, err := peer.ReadRuntimeProjectEvents(ctx, key, testOwnerBearer, cursor, true)
	if err != nil || len(page.Items) != 2 || page.Items[0].Kind != "knowledge_retention_applied" || page.Items[1].Kind != "task_created" {
		t.Fatalf("expected exactly one settlement before the peer advanced the root: %+v (%v)", page, err)
	}
}

func TestLiveScyllaTenantReplaysKnowledgeRetentionWithGraphStorageOffline(t *testing.T) {
	_, writer, peer := liveRuntimeStores(t)
	verifyKnowledgeRetentionReplayWithGraphStorageOffline(t, writer, peer)
}

func TestLiveScyllaTenantResumesKnowledgeRetentionWithAvailableQuorum(t *testing.T) {
	_, writer, peer := liveRuntimeStores(t)
	key, ref, file, blobs, protected, orphans := setupKnowledgeRetentionFixture(t, writer, peer)
	in := knowledgeRetentionFixturePolicy(key)
	in.Apply = true
	work := reserveKnowledgeRetentionFixture(t, writer, key, in)
	fence, err := writer.beginProjectGraphMaintenance(t.Context(), key, testOwnerBearer,
		GraphPruneInput{Operation: work.Operation, Before: work.Before, Limit: work.Limit, Apply: true}, true)
	if err != nil || fence.Generation == 0 || !fence.Knowledge {
		t.Fatalf("persist interrupted graph generation = %+v, %v", fence, err)
	}
	waitForFixtureReplicaStop(t)
	// A restarted server must be able to bootstrap and accept the Owner's retry.
	if err := peer.BootstrapRuntimeOwner(t.Context(), key.Tenant, testOwnerBearer); err != nil {
		t.Fatalf("bootstrap while recovering an abandoned graph generation: %v", err)
	}
	if actor, err := peer.AuthenticateRuntime(t.Context(), key.Tenant, testOwnerBearer); err != nil || !actor.Owner {
		t.Fatalf("authenticate Owner after server restart: %+v, %v", actor, err)
	}
	removed := filepath.Join(blobs.Directory, work.Objects[0].Repository, work.Objects[0].Name)
	assertKnowledgeRetention(t, peer, key, ref, file, protected, orphans, in, removed)
}
