//go:build mongodb_integration

// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/graphblob"
)

func verifyMongoRetentionCommitReadback(t *testing.T, writer, peer *Store) {
	t.Helper()
	for _, scenario := range []struct {
		name       string
		commitSkip int
		journaled  bool
	}{
		{name: "prepared journal", commitSkip: 1, journaled: true},
		{name: "settled result", commitSkip: 2},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			ctx := t.Context()
			key, writer, peer, blobs, orphan := mongoRetentionCommitFixture(t, writer, peer, "retention-reply-"+fmt.Sprint(scenario.commitSkip))
			in := mongoRetentionCommitInput(key)
			before := mongoPlanControlCursor(t, peer, key)
			monitored, stop := loseCommitReplyAfter(t, writer, scenario.commitSkip, func() {
				if scenario.journaled {
					if _, err := os.Stat(orphan); err != nil || blobs.removals != 0 || blobs.lists != 1 {
						t.Fatalf("object was removed before journal commit: %v", err)
					}
				} else {
					if _, err := os.Stat(orphan); !errors.Is(err, os.ErrNotExist) || blobs.removals != 1 || blobs.lists != 2 {
						t.Fatalf("settlement was attempted before retiring the object: %v", err)
					}
				}
				waitForMongoRetentionCommit(t, peer, key, in, scenario.journaled)
			})
			got, err := monitored.RetainRuntimeKnowledge(ctx, key, reconciliationOwner, in)
			stop()
			if err != nil || got != (storage.RuntimeKnowledgeRetentionResult{GraphObjects: 1}) || blobs.removals != 1 || blobs.lists != 2 {
				t.Fatalf("original cleanup result was not recovered once: %+v, lists=%d removals=%d (%v)", got, blobs.lists, blobs.removals, err)
			}
			if _, err := os.Stat(orphan); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("reserved object still exists: %v", err)
			}
			assertMongoRetentionJournal(t, peer, key, false)
			assertMongoWorkerEventDelta(t, peer, key, before, 2)
		})
	}

	t.Run("completed file-only retention replays under the project lock", func(t *testing.T) {
		ctx := t.Context()
		key := reconciliationProject(t, writer, "retention-locked-file-only")
		ownerWriter, ownerPeer := *writer, *peer
		ownerWriter.contentKeys = graphFixtureKeyring(t)
		ownerPeer.contentKeys = ownerWriter.contentKeys
		ownerWriter.graphBlobs, ownerPeer.graphBlobs = nil, nil
		first := mongoRecoveryFile(key, "retention-old-file", "First version.", 0)
		mongoWriteRecoveryFile(t, &ownerWriter, key, first)
		mongoWriteRecoveryFile(t, &ownerWriter, key, mongoRecoveryFile(key, "retention-current-file", "Second version.", 1))
		id := memoryRevisionID{Memory: memoryKey(keyForProject(key), first.Address()), Version: 1}
		if aged, err := ownerWriter.db.Collection(memoryRevisionCollection).UpdateByID(ctx, id, bson.M{
			"$set": bson.M{"created_at": time.Now().Add(-48 * time.Hour)},
		}); err != nil || aged.ModifiedCount != 1 {
			t.Fatalf("could not age the disposable file: %v", err)
		}
		in := mongoRetentionCommitInput(key)
		before := mongoPlanControlCursor(t, &ownerPeer, key)
		original, err := ownerWriter.RetainRuntimeKnowledge(ctx, key, reconciliationOwner, in)
		if err != nil || original != (storage.RuntimeKnowledgeRetentionResult{FileVersions: 1}) {
			t.Fatalf("file-only retention did not remove exactly one revision: %v", err)
		}
		verifyMongoReceiptWhileLocked(t, &ownerWriter, &ownerPeer, key, original, func(ctx context.Context, changed bool) (storage.RuntimeKnowledgeRetentionResult, error) {
			replay := in
			if changed {
				replay.FileMaxAgeHours++
			}
			return ownerPeer.RetainRuntimeKnowledge(ctx, key, reconciliationOwner, replay)
		})
		assertMongoWorkerEventDelta(t, &ownerPeer, key, before, 1)
		assertMongoRetentionJournal(t, &ownerPeer, key, false)
	})

	t.Run("rejected settlement waits for the original request", func(t *testing.T) {
		ctx := t.Context()
		key, writer, peer, blobs, orphan := mongoRetentionCommitFixture(t, writer, peer, "retention-settle-rejected")
		in := mongoRetentionCommitInput(key)
		before := mongoPlanControlCursor(t, peer, key)
		var stop func()
		blobs.beforeRemove = func() { stop = rejectPlanControlCommit(t, writer) }
		out, err := writer.RetainRuntimeKnowledge(ctx, key, reconciliationOwner, in)
		if stop == nil {
			t.Fatal("fixture never reached physical removal")
		}
		stop()
		assertClaimFault(t, err, "COMMIT_UNKNOWN")
		if out != (storage.RuntimeKnowledgeRetentionResult{}) || blobs.removals != 1 || blobs.lists != 2 {
			t.Fatalf("uncertain settlement reissued external work: %+v", out)
		}
		if _, err := os.Stat(orphan); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("the committed journal did not permit removal: %v", err)
		}
		assertMongoRetentionJournal(t, peer, key, true)
		assertMongoWorkerEventDelta(t, peer, key, before, 1)
		changed := in
		changed.RequestID = "unrelated-retention"
		_, err = peer.RetainRuntimeKnowledge(ctx, key, reconciliationOwner, changed)
		assertClaimFault(t, err, "CONFLICT")
		if got, err := peer.RetainRuntimeKnowledge(ctx, key, reconciliationOwner, in); err != nil || got.GraphObjects != 1 || blobs.removals != 1 {
			t.Fatalf("the original request did not settle the absent object: %+v (%v)", got, err)
		}
		assertMongoRetentionJournal(t, peer, key, false)
		assertMongoWorkerEventDelta(t, peer, key, before, 2)
	})
}

func waitForMongoRetentionCommit(t *testing.T, peer *Store, key storage.ProjectKey, in storage.RuntimeKnowledgeRetention, journaled bool) {
	t.Helper()
	command := storage.KnowledgeRetentionReceiptKey(key.Project, in.RequestID)
	if journaled {
		command = storage.PendingKnowledgeRetentionKey(key.Project)
	}
	id := projectCommandReceiptID(keyForProject(key), command)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		found, err := runTransaction(ctx, peer.db.Client(), "", func(tx context.Context) (bool, error) {
			_, present, err := peer.findTaskResultReceipt(tx, id)
			return present, err
		})
		if err != nil {
			t.Fatal(err)
		}
		if found {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("peer never saw majority commit of %s", command.Kind)
		case <-ticker.C:
		}
	}
}

type mongoRetentionCommitBlobs struct {
	graphblob.Local
	lists, removals int
	beforeRemove    func()
}

func (s *mongoRetentionCommitBlobs) List(ctx context.Context, repository string) ([]graphblob.Candidate, error) {
	s.lists++
	return s.Local.List(ctx, repository)
}

func (s *mongoRetentionCommitBlobs) RemoveCandidate(ctx context.Context, repository string, candidate graphblob.Candidate) (bool, error) {
	s.removals++
	if s.beforeRemove != nil {
		s.beforeRemove()
	}
	return s.Local.RemoveCandidate(ctx, repository, candidate)
}

func mongoRetentionCommitFixture(t *testing.T, writer, peer *Store, label string) (storage.ProjectKey, *Store, *Store, *mongoRetentionCommitBlobs, string) {
	t.Helper()
	key := reconciliationProject(t, writer, label)
	ref := mongoReconciliationLink(t, writer, key, mongoReconciliationBinding(key, "retention-repo"))
	blobs := &mongoRetentionCommitBlobs{Local: graphblob.Local{Directory: filepath.Join(t.TempDir(), "graph-blobs")}}
	namespace := graphBlobDirectory(runtimeRepositoryID(ref))
	body := []byte("unreferenced graph content")
	digest := bytesDigest(body)
	if err := blobs.Put(t.Context(), namespace, digest, body); err != nil {
		t.Fatal(err)
	}
	orphan := filepath.Join(blobs.Directory, namespace, digest+".json")
	old := time.Now().Add(-48 * time.Hour)
	if err := os.Chtimes(orphan, old, old); err != nil {
		t.Fatal(err)
	}
	writerCopy, peerCopy := *writer, *peer
	writerCopy.graphBlobs, peerCopy.graphBlobs = blobs, blobs
	return key, &writerCopy, &peerCopy, blobs, orphan
}

func mongoRetentionCommitInput(key storage.ProjectKey) storage.RuntimeKnowledgeRetention {
	return storage.RuntimeKnowledgeRetention{RequestID: "retain-once", BlobMinAgeHours: 24,
		MemoryFileRetentionInput: storage.MemoryFileRetentionInput{Project: key.Project, Apply: true, FileKeepVersions: 1, FileMaxAgeHours: 24, Limit: 2}}
}

func assertMongoRetentionJournal(t *testing.T, store *Store, key storage.ProjectKey, pending bool) {
	t.Helper()
	id := projectCommandReceiptID(keyForProject(key), storage.PendingKnowledgeRetentionKey(key.Project))
	if _, found, err := store.findTaskResultReceipt(t.Context(), id); err != nil || found != pending {
		t.Fatalf("expected pending retention journal=%t, got %t (%v)", pending, found, err)
	}
}

func verifyLiveKnowledgeRetentionReplay(t *testing.T, writer, reader *Store) {
	t.Helper()
	// given
	ctx := t.Context()
	key := reconciliationProject(t, writer, "knowledge-retention-replay")
	agent := createReconciliationAgent(t, writer, key, "retention-replay-agent")
	project := keyForProject(key)
	oldWriterBlobs, oldReaderBlobs, oldKeys := writer.graphBlobs, reader.graphBlobs, writer.contentKeys
	t.Cleanup(func() {
		writer.graphBlobs, reader.graphBlobs, writer.contentKeys = oldWriterBlobs, oldReaderBlobs, oldKeys
	})
	writer.contentKeys = graphFixtureKeyring(t)
	blobs := graphblob.Local{Directory: filepath.Join(t.TempDir(), "shared-graphs")}
	interrupted := &interruptedMongoRetention{Local: blobs}
	writer.graphBlobs, reader.graphBlobs = interrupted, blobs
	repository := storage.RuntimeRepository{ID: "retention-repo", Project: key.Project, Remote: "example.test/mantis/retention", OpenSpecRoot: "openspec"}
	if _, err := writer.LinkRuntimeRepository(ctx, key, reconciliationOwner, repository); err != nil {
		t.Fatal(err)
	}
	ref := storage.MemoryFileRef{Project: key.Project, Machine: "retention-fixture", LogicalPath: "AGENTS.md"}
	for version := 0; version < 2; version++ {
		body := fmt.Sprintf("guide version %d", version+1)
		in := storage.RuntimeMemoryFileSync{MemoryFileRef: ref, ExpectedVersion: version, Body: body,
			RequestID: fmt.Sprintf("file-version-%d", version+1), Fingerprint: bytesDigest([]byte(body))}
		if saved, err := writer.SyncRuntimeMemoryFile(ctx, key, reconciliationOwner, in); err != nil || saved.Head.Version != version+1 {
			t.Fatalf("could not seed file version %d: %+v (%v)", version+1, saved, err)
		}
	}
	old := time.Now().UTC().Add(-48 * time.Hour)
	revision := memoryRevisionID{Memory: memoryKey(project, ref.Address()), Version: 1}
	result, err := writer.db.Collection(memoryRevisionCollection).UpdateByID(ctx, revision, bson.M{"$set": bson.M{"created_at": old}})
	if err != nil || result.ModifiedCount != 1 {
		t.Fatalf("could not age the older file revision: %v", err)
	}
	namespace := graphBlobDirectory(repositoryID{Scope: project, Repo: repository.ID})
	body := []byte("unreferenced graph content from an abandoned publication")
	digest := bytesDigest(body)
	if err := blobs.Put(ctx, namespace, digest, body); err != nil {
		t.Fatal(err)
	}
	orphan := filepath.Join(blobs.Directory, namespace, digest+".json")
	if err := os.Chtimes(orphan, old, old); err != nil {
		t.Fatal(err)
	}
	in := storage.RuntimeKnowledgeRetention{MemoryFileRetentionInput: storage.MemoryFileRetentionInput{
		Project: key.Project, Apply: true, FileKeepVersions: 1, FileMaxAgeHours: 24, Limit: 2,
	}, BlobMinAgeHours: 24, RequestID: "one-retention-batch"}
	initial, err := reader.SnapshotRuntimeProject(ctx, key, reconciliationOwner)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := writer.RetainRuntimeKnowledge(ctx, key, reconciliationOwner, in); err == nil || interrupted.removed == "" {
		t.Fatalf("expected interruption after external removal, removed=%q (%v)", interrupted.removed, err)
	}
	if _, err := os.Stat(orphan); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("graph object was not physically removed: %v", err)
	}
	pendingKey := projectCommandReceiptID(project, storage.PendingKnowledgeRetentionKey(key.Project))
	if _, found, err := reader.findTaskResultReceipt(ctx, pendingKey); err != nil || !found {
		t.Fatalf("external deletion did not leave the original pending batch: %v", err)
	}
	if count, err := reader.db.Collection(memoryRevisionCollection).CountDocuments(ctx, bson.M{"_id": revision}); err != nil || count != 0 {
		t.Fatalf("file revision and pending batch did not commit together: count=%d (%v)", count, err)
	}
	want := storage.RuntimeKnowledgeRetentionResult{FileVersions: 1, GraphObjects: 1}
	if got, err := reader.RetainRuntimeKnowledge(ctx, key, reconciliationOwner, in); err != nil || got != want {
		t.Fatalf("peer did not settle the original batch: %+v (%v)", got, err)
	}
	if _, found, err := reader.findTaskResultReceipt(ctx, pendingKey); err != nil || found {
		t.Fatalf("settling the batch left the pending entry: found=%t (%v)", found, err)
	}
	settled, err := reader.ReadRuntimeProjectEvents(ctx, key, reconciliationOwner, initial.Cursor, true)
	if err != nil || len(settled.Items) != 2 || settled.Items[0].Kind != "knowledge_retention_prepared" ||
		settled.Items[1].Kind != "knowledge_retention_applied" {
		t.Fatalf("expected one preparation and one settlement event: %+v (%v)", settled, err)
	}
	if err := os.Rename(blobs.Directory, blobs.Directory+"-offline"); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(blobs.Directory, []byte("unavailable graph directory"), 0600); err != nil {
		t.Fatal(err)
	}

	// when
	got, err := writer.RetainRuntimeKnowledge(ctx, key, reconciliationOwner, in)

	// then
	if err != nil || got != want {
		t.Fatalf("settled receipt depended on the offline graph volume: %+v (%v)", got, err)
	}
	changed := in
	changed.Limit++
	_, err = writer.RetainRuntimeKnowledge(ctx, key, reconciliationOwner, changed)
	assertClaimFault(t, err, "CONFLICT")
	_, err = writer.RetainRuntimeKnowledge(ctx, key, agent, in)
	assertClaimFault(t, err, "FORBIDDEN")
	changed.RequestID = "requires-the-graph-volume"
	if _, err := writer.RetainRuntimeKnowledge(ctx, key, reconciliationOwner, changed); err == nil {
		t.Fatal("a new cleanup ran with the graph volume offline")
	}
	items, err := reader.ReadRuntimeProjectEvents(ctx, key, reconciliationOwner, settled.Next, true)
	if err != nil || len(items.Items) != 0 || items.Next != settled.Next {
		t.Fatalf("receipt replay or a rejected request added an event: %+v (%v)", items, err)
	}
}
