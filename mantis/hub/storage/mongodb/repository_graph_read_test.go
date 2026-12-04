// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/codeindex"
	"mantis.local/mantis/hub/storage"
)

func TestMongoGraphStatusUsesCurrentSourceGrantForHistoricalCommit(t *testing.T) {
	// given
	ref, repo := repositoryBranchFixture()
	commit := strings.Repeat("a", 40)
	profile := codeindex.Profile{IndexerVersion: "codegraph-v1", IndexConfigSHA256: strings.Repeat("b", 64)}
	id := graphSnapshotKey(repo.ID, commit, profile)
	snapshot := graphSnapshotDocument{ID: id,
		Value: storage.GraphSnapshot{ID: id.Snapshot, Commit: commit, Profile: profile, ContentSHA256: strings.Repeat("c", 64),
			ContentBytes: 50, CreatedAt: claimTime},
		Object: graphObject{Digest: strings.Repeat("d", 64), Size: 102, KeyID: "fixture"}}
	reads := append(claimFenceReplies()[:3:3], findTasksReply(projectCollection, projectState{ID: repo.ID.Scope}),
		findTasksReply(repositoryCollection, repo))
	policy := bson.M{"_id": repo.ID, "version": int64(2), "mode": "restricted",
		"grants": bson.A{bson.M{"agent": "agent", "branches": bson.A{"dev/fix"}}}}
	allowed := append(reads[:len(reads):len(reads)], findTasksReply(repositoryRefPolicyCollection, policy), findTasksReply(graphSnapshotCollection, snapshot))
	ok := mongoWriteAccepted()
	store, commands := mockTaskStore(t, append(allowed[:len(allowed):len(allowed)],
		findTasksReply(graphBuildCollection, bson.M{"_id": graphBuildID{Repository: repo.ID, Build: "graphjob_allowed"}}), ok)...)

	// when
	result, err := store.RuntimeGraphStatus(t.Context(), ref, "fixture-worker", "", commit)

	// then
	if err != nil || result.State != "ready" || result.Snapshot == nil || result.Snapshot.ID != snapshot.Value.ID ||
		result.Branch != "" || len(*commands) != 9 {
		t.Fatalf("commit history was not available through a granted source ref: %+v (%v)", result, err)
	}
	filter := (*commands)[7].Command.Lookup("filter").Document()
	branches, err := filter.Lookup("branch", "$in").Array().Values()
	if err != nil || len(branches) != 1 || branches[0].StringValue() != "dev/fix" ||
		filter.Lookup("snapshot_id").StringValue() != snapshot.Value.ID {
		t.Fatal("authorization did not check exact snapshot provenance on the granted branch")
	}

	t.Run("revoked source grant removes history", func(t *testing.T) {
		peer, _ := mockTaskStore(t, append(allowed[:len(allowed):len(allowed)], findTasksReply(graphBuildCollection), ok)...)
		result, err := peer.RuntimeGraphStatus(t.Context(), ref, "fixture-worker", "", commit)
		if err != nil || result.State != "not_indexed" || result.Snapshot != nil || result.RemoteHead != "" {
			t.Fatalf("history exposed a protected commit: %+v (%v)", result, err)
		}
	})
}

func TestMongoGraphDefaultReportsStaleSnapshotWhileHeadIsBuilding(t *testing.T) {
	ref, repo := repositoryBranchFixture()
	profile := codeindex.Profile{IndexerVersion: "codegraph-v1", IndexConfigSHA256: strings.Repeat("b", 64)}
	old, current := strings.Repeat("a", 40), strings.Repeat("c", 40)
	id := graphSnapshotKey(repo.ID, old, profile)
	snapshot := graphSnapshotDocument{ID: id,
		Value: storage.GraphSnapshot{ID: id.Snapshot, Commit: old, Profile: profile, ContentSHA256: strings.Repeat("d", 64),
			ContentBytes: 50, CreatedAt: claimTime},
		Object: graphObject{Digest: strings.Repeat("e", 64), Size: 102, KeyID: "fixture"}}
	build := graphBuildDocument{ID: graphBuildID{Repository: repo.ID, Build: "graphjob_new"}, Branch: "main", Commit: current, Profile: profile,
		Created: claimTime, State: "building"}
	target := graphTarget{ID: graphTargetID{Repository: repo.ID, Branch: "main"}, Desired: build.ID.Build, Current: snapshot.Value.ID}
	inventory := repositoryBranchInventory{ID: repo.ID, Version: 3, DefaultBranch: "main",
		Branches: []storage.RepositoryBranch{{Name: "main", Commit: current}}, ObservedAt: claimTime}
	replies := append(ownerReviewFence()[:2:2], findTasksReply(projectCollection, projectState{ID: repo.ID.Scope}),
		findTasksReply(repositoryCollection, repo), findTasksReply(repositoryBranchCollection, inventory),
		findTasksReply(graphTargetCollection, target), findTasksReply(graphBuildCollection, build), findTasksReply(graphSnapshotCollection, snapshot),
		mongoWriteAccepted())
	store, _ := mockTaskStore(t, replies...)
	status, err := store.RuntimeGraphStatus(t.Context(), ref, "fixture-owner", "", "")
	if err != nil || status.Branch != "main" || status.InventoryVersion != 3 || status.State != "building" ||
		status.RemoteHead != current || !status.Stale || status.Snapshot == nil || status.Snapshot.Commit != old {
		t.Fatalf("status did not separate the observed head from the latest ready graph: %+v (%v)", status, err)
	}
}
