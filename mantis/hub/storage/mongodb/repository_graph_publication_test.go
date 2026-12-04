// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/codeindex"
	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/graphblob"
)

func TestMongoGraphPublicationRetainsLateSnapshotWithoutChangingCurrentBranch(t *testing.T) {
	// given
	ref, repo := repositoryBranchFixture()
	keys := graphFixtureKeyring(t)
	build := graphBuildDocument{
		ID: graphBuildID{Repository: repo.ID, Build: "graphjob_late"}, Branch: "main", Commit: strings.Repeat("a", 40),
		Profile: codeindex.Profile{IndexerVersion: "codegraph-v1", IndexConfigSHA256: strings.Repeat("b", 64)},
		Created: claimTime, State: "building",
	}
	coverage := codeindex.Coverage{Scope: ".", Languages: []string{}, Exclusions: []string{}}
	body, err := json.Marshal(codeindex.Artifact{Commit: build.Commit, Profile: build.Profile,
		Coverage: coverage, Nodes: []codeindex.Node{}, Edges: []codeindex.Edge{}})
	if err != nil {
		t.Fatal(err)
	}
	artifact := storage.RuntimeGraphArtifact{Digest: digestCredential(string(body)), Body: body, Coverage: coverage}
	inventory := bson.M{"_id": repo.ID, "version": int64(2), "default_branch": "main",
		"branches": []storage.RepositoryBranch{{Name: "main", Commit: strings.Repeat("c", 40)}}, "observed_at": claimTime}
	tag, err := keys.VerificationTag(keys.ActiveID(), "mantis-mongodb-graph/v1:"+ref.Tenant+"\x00"+ref.Project)
	if err != nil {
		t.Fatal(err)
	}
	ok := mongoWriteAccepted()
	reads := append(ownerReviewFence()[:2:2], findTasksReply(projectCollection, projectState{ID: repo.ID.Scope}),
		findTasksReply("repository_graph_builds", build), findTasksReply("repository_graph_snapshots"), ok)
	writes := append(ownerReviewFence(), findTasksReply("repository_graph_builds", build), findTasksReply("repository_graph_snapshots"),
		findTasksReply(graphKeyCollection), reflectMongoValue(bson.M{"tag": tag}), ok, ok, findTasksReply(repositoryBranchCollection, inventory), ok)
	store, seen := mockTaskStore(t, append(reads, writes...)...)
	directory := filepath.Join(t.TempDir(), "blobs")
	store.graphBlobs = graphblob.Local{Directory: directory}
	store.contentKeys = keys

	// when
	publication, err := store.PublishRuntimeGraph(t.Context(), ref, "fixture-owner", build.runtimeBuild(), artifact)

	// then
	if err != nil || publication.Current || publication.Snapshot.Commit != build.Commit ||
		publication.Snapshot.ContentSHA256 != artifact.Digest || len(*seen) != 17 {
		t.Fatalf("late valid result was not retained as historical evidence: %+v (%v)", publication, err)
	}
	insert := (*seen)[13].Command
	doc := handoffReceiptFromInsert[graphSnapshotDocument](t, insert)
	if doc.Value.ID != publication.Snapshot.ID || !storage.ValidSHA256(doc.Object.Digest) || doc.Object.Digest == artifact.Digest ||
		(*seen)[14].Command.Lookup("txnNumber").AsInt64() != insert.Lookup("txnNumber").AsInt64() ||
		(*seen)[16].CommandName != "commitTransaction" {
		t.Fatal("the immutable snapshot and ready build must commit together")
	}
	files, err := filepath.Glob(filepath.Join(directory, "*", "*.json"))
	if err != nil || len(files) != 1 {
		t.Fatalf("expected one durably staged blob: %v (%v)", files, err)
	}
	raw, err := os.ReadFile(files[0])
	if err != nil || bytes.Contains(raw, body) || digestCredential(string(raw)) != doc.Object.Digest {
		t.Fatal("the object did not store the protected bytes named by the snapshot")
	}

	t.Run("keyed publication replays without accessing the object", func(t *testing.T) {
		keyed := artifact
		keyed.RequestID = "publish-late"
		before := append(reads[:4:4], findTasksReply(receiptCollection), reads[4], ok)
		after := append(writes[:4:4], findTasksReply(receiptCollection))
		after = append(after, writes[4:len(writes)-1]...)
		after = append(after, ok, ok, ok, ok)
		writer, commands := mockTaskStore(t, append(before, after...)...)
		writer.graphBlobs = graphblob.Local{Directory: filepath.Join(t.TempDir(), "blobs")}
		writer.contentKeys = keys
		original, err := writer.PublishRuntimeGraph(t.Context(), ref, "fixture-owner", build.runtimeBuild(), keyed)
		if err != nil || original.Current || original.Snapshot.ID == "" || len(*commands) != len(before)+len(after) {
			t.Fatalf("keyed publication did not save the late result: %+v %v", original, err)
		}
		receipt := handoffReceiptFromInsert[taskResultReceipt](t, (*commands)[len(*commands)-2].Command)
		event := handoffReceiptFromInsert[eventDocument](t, (*commands)[len(*commands)-3].Command)
		if receipt.ID.Kind != storage.GraphPublicationKind || event.Value.Kind != storage.GraphPublicationEvent {
			t.Fatal("the keyed publication did not save its project event and receipt")
		}
		peer, replay := mockTaskStore(t, append(reads[:4:4], findTasksReply(receiptCollection, receipt), ok)...)
		peer.graphBlobs = graphblob.Local{Directory: filepath.Join(t.TempDir(), "absent-objects")}
		peer.contentKeys = keys
		recovered, err := peer.PublishRuntimeGraph(t.Context(), ref, "fixture-owner", build.runtimeBuild(), keyed)
		if err != nil || recovered.Current != original.Current || recovered.Snapshot.ID != original.Snapshot.ID || len(*replay) != 6 {
			t.Fatalf("keyed replay did not return the original publication: %+v %v", recovered, err)
		}
	})

	t.Run("exclusive collection blocks staging and publication", func(t *testing.T) {
		guard, err := store.lockGraphProject(t.Context(), repo.ID.Scope, true)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = guard.Close() }()
		peer, commands := mockTaskStore(t, reads...)
		peer.graphBlobs, peer.contentKeys = store.graphBlobs, keys
		_, err = peer.PublishRuntimeGraph(t.Context(), ref, "fixture-owner", build.runtimeBuild(), artifact)
		assertClaimFault(t, err, "CONFLICT")
		if len(*commands) != len(reads) {
			t.Fatal("contended publication entered its write transaction")
		}
		kept, err := filepath.Glob(filepath.Join(directory, "*", "*.json"))
		if err != nil || len(kept) != 1 || kept[0] != files[0] {
			t.Fatalf("contended publication staged a new artifact: %v (%v)", kept, err)
		}
	})

	t.Run("opening bytes rechecks the current source permission", func(t *testing.T) {
		status := storage.GraphStatus{RepositoryRef: build.runtimeBuild().RepositoryRef, Snapshot: &doc.Value, State: "ready"}
		fences := append(claimFenceReplies()[:3:3], findTasksReply(projectCollection, projectState{ID: repo.ID.Scope}),
			findTasksReply(repositoryCollection, repo))
		allowed := bson.M{"_id": repo.ID, "version": int64(1), "mode": "restricted",
			"grants": bson.A{bson.M{"agent": "agent", "branches": bson.A{"main"}}}}
		revoked := bson.M{"_id": repo.ID, "version": int64(2), "mode": "restricted", "grants": bson.A{}}
		prefix := append(fences[:len(fences):len(fences)], findTasksReply(repositoryRefPolicyCollection, allowed),
			findTasksReply(graphBuildCollection, bson.M{"_id": build.ID}), findTasksReply(graphSnapshotCollection, doc))
		firstCheck := append(prefix[:len(prefix):len(prefix)], findTasksReply(graphKeyCollection, bson.M{"tag": tag}), ok)
		t.Run("exclusive collection blocks artifact reads", func(t *testing.T) {
			guard, err := store.lockGraphProject(t.Context(), repo.ID.Scope, true)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = guard.Close() }()
			peer, commands := mockTaskStore(t, firstCheck...)
			peer.graphBlobs, peer.contentKeys = store.graphBlobs, keys
			raw, err := peer.RuntimeGraphArtifact(t.Context(), ref, "fixture-worker", status)
			assertClaimFault(t, err, "CONFLICT")
			if raw != nil || len(*commands) != len(firstCheck) {
				t.Fatal("contended artifact read continued beyond initial permission check")
			}
		})
		t.Run("unchanged grant returns the verified artifact", func(t *testing.T) {
			replies := append(firstCheck[:len(firstCheck):len(firstCheck)], prefix...)
			peer, _ := mockTaskStore(t, append(replies, ok)...)
			peer.graphBlobs, peer.contentKeys = store.graphBlobs, keys
			raw, err := peer.RuntimeGraphArtifact(t.Context(), ref, "fixture-worker", status)
			if err != nil || !bytes.Equal(raw, body) {
				t.Fatalf("verified graph was not returned: %v", err)
			}
		})
		t.Run("permission removed before release suppresses bytes", func(t *testing.T) {
			replies := append(firstCheck[:len(firstCheck):len(firstCheck)], fences...)
			peer, _ := mockTaskStore(t, append(replies, findTasksReply(repositoryRefPolicyCollection, revoked), ok)...)
			peer.graphBlobs, peer.contentKeys = store.graphBlobs, keys
			raw, err := peer.RuntimeGraphArtifact(t.Context(), ref, "fixture-worker", status)
			assertClaimFault(t, err, "FORBIDDEN")
			if raw != nil {
				t.Fatal("revoked graph access exposed artifact bytes")
			}
		})
	})
}

func graphFixtureKeyring(t *testing.T) *storage.ContentKeyring {
	t.Helper()
	path := filepath.Join(t.TempDir(), "keyring.json")
	raw := []byte(`{"active":"fixture","keys":{"fixture":"YWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWE="}}`)
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	ring, err := storage.LoadContentKeys(path)
	if err != nil {
		t.Fatal(err)
	}
	return ring
}

func TestMongoGraphKeyRejectsNewKeyWhenPriorKeyIsUnavailable(t *testing.T) {
	project := keyForProject(claimProject)
	old := bson.M{"_id": contentKeyID{Project: project, KeyID: "unavailable"}, "tag": bytes.Repeat([]byte{1}, 32)}
	store, commands := mockTaskStore(t, findTasksReply(graphKeyCollection, old))
	store.contentKeys = graphFixtureKeyring(t)

	err := store.verifyGraphKey(t.Context(), project, store.contentKeys.ActiveID(), true)
	if err == nil || len(*commands) != 1 || (*commands)[0].CommandName != "find" {
		t.Fatalf("the key registry attempted registration before checking an unavailable prior key: %v", err)
	}
}
