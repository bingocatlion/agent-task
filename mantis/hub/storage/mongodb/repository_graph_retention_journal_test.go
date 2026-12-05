// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/graphblob"
)

type interruptedMongoRetention struct {
	graphblob.Local
	removed string
}

// RemoveCandidate deletes the first observed object before reporting a failed response.
func (s *interruptedMongoRetention) RemoveCandidate(ctx context.Context, repo string, candidate graphblob.Candidate) (bool, error) {
	removed, err := s.Local.RemoveCandidate(ctx, repo, candidate)
	if err != nil || !removed {
		return removed, err
	}
	s.removed = candidate.(graphblob.JournalCandidate).RetentionName()
	return true, io.ErrUnexpectedEOF
}

// TestMongoKnowledgeRetentionReconcilesInterruptedBatch crosses the storage and transaction boundaries.
func TestMongoKnowledgeRetentionReconcilesInterruptedBatch(t *testing.T) {
	const owner = "fixture-owner"
	ctx := t.Context()
	p := keyForProject(claimProject)
	repo := repositoryID{Scope: p, Repo: "journal-repo"}
	blobs := graphblob.Local{Directory: filepath.Join(t.TempDir(), "blobs")}
	directory := graphBlobDirectory(repo)
	root := filepath.Join(blobs.Directory, directory)
	if err := os.MkdirAll(root, 0700); err != nil {
		t.Fatal(err)
	}
	old := claimTime.Add(-48 * time.Hour)
	write := func(name, text string) string {
		t.Helper()
		path := filepath.Join(root, name)
		if err := os.WriteFile(path, []byte(text), 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(path, old, old); err != nil {
			t.Fatal(err)
		}
		return path
	}
	const objectA, objectB = ".stage-OriginalA", ".stage-OriginalB"
	write(objectA, "old bytes")
	write(objectB, "old bytes")
	file := storage.MemoryRef{Project: p.Project, Scope: "file", Key: "workstation/AGENTS.md"}
	revision := memoryRevisionID{Memory: memoryKey(p, file), Version: 1}
	eligible := bson.M{"_id": revision, "created_at": old, "newer": 1, "current": 2, "retired": 0}
	in := storage.RuntimeKnowledgeRetention{RequestID: "batch-original", BlobMinAgeHours: 24,
		MemoryFileRetentionInput: storage.MemoryFileRetentionInput{
			Project: p.Project, FileKeepVersions: 1, FileMaxAgeHours: 24, Limit: 2, Apply: true,
		},
	}
	ok := mongoWriteAccepted()
	permit := append(ownerReviewFence()[:2:2], findTasksReply(projectCollection, projectState{ID: p}), findTasksReply(receiptCollection), ok)
	readFinal := append(slices.Clone(permit), ownerReviewFence()...)
	readFinal = append(readFinal, findTasksReply(receiptCollection))
	prepareRead := append(slices.Clone(readFinal), findTasksReply(receiptCollection),
		findTasksReply(repositoryCollection, bson.M{"_id": repo}), findTasksReply(memoryRevisionCollection, eligible))
	prepare := append(slices.Clone(prepareRead), ok, ok, ok, ok, ok)
	ambiguous := bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: 50},
		{Key: "errorLabels", Value: bson.A{"UnknownTransactionCommitResult"}}}
	unconfirmed, _ := mockTaskStore(t, append(slices.Clone(prepare[:len(prepare)-1]), ambiguous)...)
	unconfirmed.graphBlobs = blobs
	_, err := unconfirmed.RetainRuntimeKnowledge(ctx, claimProject, owner, in)
	assertClaimFault(t, err, "COMMIT_UNKNOWN")
	for _, name := range []string{objectA, objectB} {
		if _, err := os.Stat(filepath.Join(root, name)); err != nil {
			t.Fatalf("cleanup removed a file before the reservation was confirmed: %v", err)
		}
	}
	first := append(slices.Clone(prepare), ownerReviewFence()...)
	writer, seen := mockTaskStore(t, append(first, ok)...)
	interrupted := &interruptedMongoRetention{Local: blobs}
	writer.graphBlobs = interrupted
	if _, err := writer.RetainRuntimeKnowledge(ctx, claimProject, owner, in); err == nil || interrupted.removed == "" {
		t.Fatalf("did not interrupt after physical deletion: %v", err)
	}
	if len(*seen) != len(first)+1 || (*seen)[len(prepare)-1].CommandName != "commitTransaction" ||
		(*seen)[len(*seen)-1].CommandName != "abortTransaction" {
		t.Fatal("MongoDB must commit the reservation before attempting external removal")
	}
	pending := handoffReceiptFromInsert[taskResultReceipt](t, (*seen)[len(prepareRead)+1].Command)
	if pending.ID.Kind != storage.PendingKnowledgeRetentionKind {
		t.Fatal("first transaction did not store a pending batch")
	}
	replacement := objectB
	if interrupted.removed == objectB {
		replacement = objectA
	}
	newVersion := write("replacement", "new bytes")
	if err := os.Rename(newVersion, filepath.Join(root, replacement)); err != nil {
		t.Fatal(err)
	}
	late := write(".stage-Late", "unreserved")
	readPending := append(slices.Clone(readFinal), findTasksReply(receiptCollection, pending))
	changedLimit, changedID := in, in
	changedLimit.Limit, changedID.RequestID = 1, "batch-new"
	for _, conflictingInput := range []storage.RuntimeKnowledgeRetention{changedLimit, changedID} {
		conflicting, _ := mockTaskStore(t, append(slices.Clone(readPending), ok)...)
		conflicting.graphBlobs = blobs
		_, err = conflicting.RetainRuntimeKnowledge(ctx, claimProject, owner, conflictingInput)
		assertClaimFault(t, err, "CONFLICT")
	}

	resume := append(slices.Clone(readPending), ok)
	resume = append(resume, ownerReviewFence()...)
	resume = append(resume, ok, ok, ok, ok)
	unknown, pendingCommands := mockTaskStore(t, append(slices.Clone(resume), ambiguous)...)
	unknown.graphBlobs = blobs
	result, err := unknown.RetainRuntimeKnowledge(ctx, claimProject, owner, in)
	assertClaimFault(t, err, "COMMIT_UNKNOWN")
	finishes := 0
	for _, entry := range *pendingCommands {
		if collection, ok := entry.Command.Lookup("delete").StringValueOK(); ok && collection == receiptCollection {
			finishes++
		}
	}
	if result != (storage.RuntimeKnowledgeRetentionResult{}) || finishes != 1 {
		t.Fatalf("ambiguous final commit attempted cleanup %d times and returned %+v", finishes, result)
	}

	peer, resumed := mockTaskStore(t, append(resume, ok)...)
	peer.graphBlobs = blobs
	result, err = peer.RetainRuntimeKnowledge(ctx, claimProject, owner, in)
	want := storage.RuntimeKnowledgeRetentionResult{FileVersions: 1, GraphObjects: 1}
	if err != nil || result != want {
		t.Fatalf("peer did not reconcile the original result: %+v, %v", result, err)
	}
	for _, path := range []string{filepath.Join(root, replacement), late} {
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("cleanup affected a replacement or an unreserved graph: %v", err)
		}
	}
	for _, entry := range *resumed {
		if collection, ok := entry.Command.Lookup("find").StringValueOK(); ok && collection == repositoryCollection {
			t.Fatal("retry performed a new candidate scan")
		}
	}
	event := handoffReceiptFromInsert[eventDocument](t, (*resumed)[len(*resumed)-2].Command)
	if event.Value.Kind != "knowledge_retention_applied" {
		t.Fatalf("resume did not commit a completion event: %+v", event)
	}
}
