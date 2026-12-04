// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/graphblob"
)

// TestMongoKnowledgeRetentionReplaysReceipt checks the same keyed operation through a second store.
func TestMongoKnowledgeRetentionReplaysReceipt(t *testing.T) {
	const owner = "fixture-owner"
	p := keyForProject(claimProject)
	in := storage.RuntimeKnowledgeRetention{RequestID: "retention-v1", BlobMinAgeHours: 24,
		MemoryFileRetentionInput: storage.MemoryFileRetentionInput{
			Project: p.Project, FileKeepVersions: 3, FileMaxAgeHours: 24, Limit: 2, Apply: true,
		},
	}
	fingerprint, err := in.Fingerprint()
	if err != nil {
		t.Fatal(err)
	}
	want := storage.RuntimeKnowledgeRetentionResult{FileVersions: 2, GraphObjects: 1}
	body, err := json.Marshal(want)
	if err != nil {
		t.Fatal(err)
	}
	command := storage.KnowledgeRetentionReceiptKey(p.Project, in.RequestID)
	row := taskResultReceipt{ID: receiptID{Scope: p, Principal: command.Principal, Kind: command.Kind, Request: command.RequestID},
		Fingerprint: fingerprint, Count: 1, Body: body}
	replies := append(ownerReviewFence(), findTasksReply(receiptCollection, row), mongoWriteAccepted())
	peer, commands := mockTaskStore(t, replies...)
	got, err := peer.RetainRuntimeKnowledge(t.Context(), claimProject, owner, in)
	if err != nil || got != want {
		t.Fatalf("peer did not return the original cleanup receipt: %+v, %v", got, err)
	}
	if len(*commands) != len(replies) || (*commands)[len(replies)-2].Command.Lookup("find").StringValue() != receiptCollection {
		t.Fatal("replay re-planned the cleanup instead of reading its receipt")
	}
}

func TestMongoKnowledgeRetentionKeepsHistoricalGraphReferences(t *testing.T) {
	// given
	const owner = "fixture-owner"
	p := keyForProject(claimProject)
	repo := repositoryID{Scope: p, Repo: "demo-repository"}
	root := filepath.Join(t.TempDir(), "blobs")
	blobs := graphblob.Local{Directory: root}
	dir := graphBlobDirectory(repo)
	makeBlob := func(body string, at time.Time) (string, string) {
		t.Helper()
		digest := bytesDigest([]byte(body))
		if err := blobs.Put(t.Context(), dir, digest, []byte(body)); err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(root, dir, digest+".json")
		if err := os.Chtimes(path, at, at); err != nil {
			t.Fatal(err)
		}
		return digest, path
	}
	refDigest, referenced := makeBlob("historical protected graph envelope", claimTime.Add(-5*time.Hour))
	orphanDigest, orphan := makeBlob("unreferenced protected graph envelope", claimTime.Add(-4*time.Hour))
	_, fresh := makeBlob("recent protected graph envelope", claimTime)
	stage := filepath.Join(root, dir, ".stage-fixture")
	if err := os.WriteFile(stage, []byte("old partial graph"), 0600); err != nil {
		t.Fatal(err)
	}
	when := claimTime.Add(-3 * time.Hour)
	if err := os.Chtimes(stage, when, when); err != nil {
		t.Fatal(err)
	}
	file := storage.MemoryRef{Project: p.Project, Scope: "file", Key: "desk/memory/notes.md"}
	id := memoryRevisionID{Memory: memoryKey(p, file), Version: 2}
	eligible := bson.M{"_id": id, "created_at": claimTime.Add(-48 * time.Hour), "newer": 3, "current": 8, "retired": 4}
	ok := mongoWriteAccepted()
	permit := append(ownerReviewFence()[:2:2], findTasksReply(projectCollection, projectState{ID: p}), ok)
	authorized := append(slices.Clone(permit), ownerReviewFence()...)
	reads := append(slices.Clone(authorized), findTasksReply(repositoryCollection, bson.M{"_id": repo}),
		findTasksReply(graphSnapshotCollection, bson.M{"_id": graphSnapshotID{Repository: repo, Snapshot: "graph_historical"}}),
		findTasksReply(graphSnapshotCollection), findTasksReply(memoryRevisionCollection, eligible))
	preview, seen := mockTaskStore(t, append(slices.Clone(reads), ok)...)
	preview.graphBlobs = blobs
	in := storage.RuntimeKnowledgeRetention{MemoryFileRetentionInput: storage.MemoryFileRetentionInput{
		Project: p.Project, FileKeepVersions: 3, FileMaxAgeHours: 24, Limit: 2}, BlobMinAgeHours: 1}

	// when
	report, err := preview.RetainRuntimeKnowledge(t.Context(), claimProject, owner, in)

	// then
	if err != nil || report.FileVersions != 1 || report.GraphObjects != 2 || len(*seen) != 12 ||
		(*seen)[11].CommandName != "commitTransaction" {
		t.Fatalf("dry run did not count the eligible files and orphans: %+v (%v)", report, err)
	}
	for i, digest := range []string{refDigest, orphanDigest} {
		f := (*seen)[8+i].Command.Lookup("filter").Document()
		if f.Lookup("_id.tenant").StringValue() != p.Tenant || f.Lookup("_id.project").StringValue() != p.Project ||
			f.Lookup("_id.repository").StringValue() != repo.Repo || f.Lookup("object.digest").StringValue() != digest {
			t.Fatal("historical references were not checked at the exact repository and object")
		}
	}
	for _, path := range []string{referenced, orphan, fresh, stage} {
		if _, err := os.Stat(path); err != nil {
			t.Fatal("preview removed a graph object")
		}
	}
	apply := in
	apply.Apply = true
	prepareReads := append(slices.Clone(authorized), findTasksReply(receiptCollection))
	prepareReads = append(prepareReads, reads[len(authorized):]...)
	prepared := append(slices.Clone(prepareReads), ok, ok, ok, ok, ok)
	closing := append(ownerReviewFence(), findTasksReply(graphSnapshotCollection), ok, ok, ok)
	t.Run("active readers prevent removal", func(t *testing.T) {
		guard, err := preview.lockGraphProject(t.Context(), p, false)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = guard.Close() }()
		peer, commands := mockTaskStore(t, permit...)
		peer.graphBlobs = blobs
		result, err := peer.RetainRuntimeKnowledge(t.Context(), claimProject, owner, apply)
		assertClaimFault(t, err, "CONFLICT")
		if result != (storage.RuntimeKnowledgeRetentionResult{}) || len(*commands) != len(permit) {
			t.Fatal("contended collection proceeded beyond read-only authorization")
		}
		for _, path := range []string{orphan, stage} {
			if _, err := os.Stat(path); err != nil {
				t.Fatal("contended collection removed an object")
			}
		}
	})
	t.Run("transient commit failure does not replay filesystem operations", func(t *testing.T) {
		transient := bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: 251},
			{Key: "errorLabels", Value: bson.A{"TransientTransactionError"}}}
		replies := append(slices.Clone(prepared), closing...)
		peer, commands := mockTaskStore(t, append(replies, transient)...)
		spy := &graphRemovalCounter{Local: blobs}
		peer.graphBlobs = spy
		result, err := peer.RetainRuntimeKnowledge(t.Context(), claimProject, owner, apply)
		if err == nil || result != (storage.RuntimeKnowledgeRetentionResult{}) || spy.removals != 2 || len(*commands) != len(replies)+1 {
			t.Fatalf("expected a single failed invocation with no confirmed result: %+v, %v, removals: %d, commands: %d",
				result, err, spy.removals, len(*commands))
		}
	})
	replies := append(slices.Clone(prepared), closing...)
	replies = append(replies, ok)
	peer, seen := mockTaskStore(t, replies...)
	peer.graphBlobs = blobs
	report, err = peer.RetainRuntimeKnowledge(t.Context(), claimProject, owner, apply)
	if err != nil || report.FileVersions != 1 || report.GraphObjects != 2 || len(*seen) != len(replies) ||
		(*seen)[len(replies)-1].CommandName != "commitTransaction" {
		t.Fatalf("apply did not remove scoped candidates: %+v (%v)", report, err)
	}
	event := handoffReceiptFromInsert[eventDocument](t, (*seen)[len(replies)-2].Command)
	if event.Value.Kind != "knowledge_retention_applied" || event.ID.Scope != p {
		t.Fatalf("wrong retention event: %+v", event)
	}
	for _, path := range []string{orphan, stage} {
		if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
			t.Fatal("eligible old orphan remained after apply")
		}
	}
	for _, path := range []string{referenced, fresh} {
		if _, err := os.Stat(path); err != nil {
			t.Fatal("retention removed a referenced or fresh object")
		}
	}
}

type graphRemovalCounter struct {
	graphblob.Local
	removals int
	err      error
}

func (spy *graphRemovalCounter) RemoveCandidate(context.Context, string, graphblob.Candidate) (bool, error) {
	spy.removals++
	return spy.err == nil, spy.err
}

func TestMongoKnowledgeRetentionRequiresSharedStorageForBoundRepositories(t *testing.T) {
	const owner = "fixture-owner"
	p := keyForProject(claimProject)
	in := storage.RuntimeKnowledgeRetention{MemoryFileRetentionInput: storage.MemoryFileRetentionInput{
		Project: p.Project, FileKeepVersions: 3, FileMaxAgeHours: 24, Limit: 2}, BlobMinAgeHours: 1}

	t.Run("registered repository stops maintenance", func(t *testing.T) {
		repo := repositoryID{Scope: p, Repo: "demo-repository"}
		replies := append(ownerReviewFence(), findTasksReply(repositoryCollection, bson.M{"_id": repo}), mongoWriteAccepted())
		store, commands := mockTaskStore(t, replies...)
		result, err := store.RetainRuntimeKnowledge(t.Context(), claimProject, owner, in)
		assertClaimFault(t, err, "VALIDATION")
		if result != (storage.RuntimeKnowledgeRetentionResult{}) || len(*commands) != len(replies) ||
			(*commands)[len(*commands)-1].CommandName != "abortTransaction" {
			t.Fatal("registered repository ran retention without graph storage")
		}
	})
	t.Run("workspace only project can count file retention", func(t *testing.T) {
		replies := append(ownerReviewFence(), findTasksReply(repositoryCollection),
			findTasksReply(memoryRevisionCollection), mongoWriteAccepted())
		store, commands := mockTaskStore(t, replies...)
		result, err := store.RetainRuntimeKnowledge(t.Context(), claimProject, owner, in)
		if err != nil || result != (storage.RuntimeKnowledgeRetentionResult{}) || len(*commands) != len(replies) ||
			(*commands)[len(*commands)-1].CommandName != "commitTransaction" {
			t.Fatalf("workspace-only project depended on graph storage: %+v (%v)", result, err)
		}
	})
}

func TestMongoKnowledgeRetentionStopsAtUncertainReferences(t *testing.T) {
	const owner = "fixture-owner"
	p := keyForProject(claimProject)
	repo := repositoryID{Scope: p, Repo: "demo-repository"}
	blobs := graphblob.Local{Directory: filepath.Join(t.TempDir(), "blobs")}
	body := []byte("protected graph envelope")
	digest := bytesDigest(body)
	directory := graphBlobDirectory(repo)
	if err := blobs.Put(t.Context(), directory, digest, body); err != nil {
		t.Fatal(err)
	}
	objectPath := filepath.Join(blobs.Directory, directory, digest+".json")
	when := claimTime.Add(-2 * time.Hour)
	if err := os.Chtimes(objectPath, when, when); err != nil {
		t.Fatal(err)
	}
	in := storage.RuntimeKnowledgeRetention{MemoryFileRetentionInput: storage.MemoryFileRetentionInput{
		Project: p.Project, FileKeepVersions: 3, FileMaxAgeHours: 24, Limit: 1, Apply: true}, BlobMinAgeHours: 1}
	ok := mongoWriteAccepted()
	permit := append(ownerReviewFence()[:2:2], findTasksReply(projectCollection, projectState{ID: p}), ok)
	authorized := append(slices.Clone(permit), ownerReviewFence()...)
	afterPending := append(slices.Clone(authorized), findTasksReply(receiptCollection))
	failure := bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: 2}, {Key: "errmsg", Value: "fixture internal error"}}
	bound := findTasksReply(repositoryCollection, bson.M{"_id": repo})
	t.Run("params are validated before opening a transaction", func(t *testing.T) {
		store, commands := mockTaskStore(t)
		invalid := in
		invalid.BlobMinAgeHours = 0
		_, err := store.RetainRuntimeKnowledge(t.Context(), claimProject, owner, invalid)
		assertClaimFault(t, err, "VALIDATION")
		if len(*commands) != 0 {
			t.Fatal("invalid retention entered the database")
		}
	})
	for _, tc := range []struct {
		name, token string
		replies     []bson.D
		removals    int
		faultCode   string
	}{
		{"project owner required before taking the lock", "fixture-worker",
			append(claimFenceReplies()[:3:3], findTasksReply(projectCollection, projectState{ID: p}), ok), 0, "FORBIDDEN"},
		{"foreign repository aborts the scan", owner,
			append(slices.Clone(afterPending), findTasksReply(repositoryCollection, bson.M{
				"_id": repositoryID{Scope: projectID{Tenant: p.Tenant, Project: "foreign"}, Repo: repo.Repo},
			}), ok), 0, ""},
		{"unavailable reference lookup leaves the object alone", owner,
			append(slices.Clone(afterPending), bound, failure, ok), 0, ""},
		{"file removal error does not publish a success event", owner,
			append(append(slices.Clone(afterPending), bound, findTasksReply(graphSnapshotCollection), findTasksReply(memoryRevisionCollection),
				ok, ok, ok, ok), append(ownerReviewFence(), findTasksReply(graphSnapshotCollection), ok)...), 1, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, commands := mockTaskStore(t, tc.replies...)
			spy := &graphRemovalCounter{Local: blobs, err: errors.New("fixture removal failed")}
			store.graphBlobs = spy
			result, err := store.RetainRuntimeKnowledge(t.Context(), claimProject, tc.token, in)
			if err == nil || result != (storage.RuntimeKnowledgeRetentionResult{}) ||
				spy.removals != tc.removals || len(*commands) != len(tc.replies) ||
				(*commands)[len(*commands)-1].CommandName != "abortTransaction" {
				t.Fatalf("maintenance crossed a failed safety check: %+v (%v), removals: %d, commands: %d",
					result, err, spy.removals, len(*commands))
			}
			if tc.faultCode != "" {
				assertClaimFault(t, err, tc.faultCode)
			}
			if _, err := os.Stat(objectPath); err != nil {
				t.Fatal("the original graph object was lost")
			}
		})
	}
}
