// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/codeindex"
	"mantis.local/mantis/hub/storage"
)

func TestMongoGraphBuildPinsObservedDefaultAndCommitsTargetTogether(t *testing.T) {
	// given
	ref, repo := repositoryBranchFixture()
	commit := strings.Repeat("a", 40)
	profile := codeindex.Profile{IndexerVersion: "codegraph-v1", IndexConfigSHA256: strings.Repeat("b", 64)}
	input := storage.GraphBuildInput{RepositoryRef: storage.RepositoryRef{Project: ref.Project, RepositoryID: ref.RepositoryID},
		ExpectedCommit: commit, Profile: profile}
	inventory := bson.M{"_id": repo.ID, "version": int64(7), "default_branch": "main",
		"branches": []storage.RepositoryBranch{{Name: "main", Commit: commit}}, "observed_at": claimTime}
	ok := mongoWriteAccepted()
	reads := append(ownerReviewFence(), findTasksReply(repositoryCollection, repo), findTasksReply(repositoryBranchCollection, inventory))
	store, commands := mockTaskStore(t, append(reads[:len(reads):len(reads)],
		findTasksReply("repository_graph_targets"), findTasksReply("repository_graph_snapshots"), ok, ok, ok)...)

	// when
	build, err := store.PrepareRuntimeGraph(t.Context(), ref, "fixture-owner", input)

	// then
	if err != nil || !identifier.MatchString(build.ID) || build.Branch != "main" || build.Commit != commit || build.Profile != profile ||
		build.ExpectedCommit != "" || build.State != "building" || build.SnapshotID != "" || len(*commands) != 10 {
		t.Fatalf("did not pin the observed default branch and indexing profile: %+v (%v)", build, err)
	}
	if (*commands)[7].Command.Lookup("insert").StringValue() != "repository_graph_builds" ||
		(*commands)[8].Command.Lookup("update").StringValue() != "repository_graph_targets" ||
		(*commands)[7].Command.Lookup("txnNumber").AsInt64() != (*commands)[8].Command.Lookup("txnNumber").AsInt64() ||
		(*commands)[9].CommandName != "commitTransaction" {
		t.Fatal("the replacement build and its branch target were not committed together")
	}

	t.Run("stale expected commit stops before reserving target", func(t *testing.T) {
		stale := input
		stale.ExpectedCommit = strings.Repeat("c", 40)
		peer, seen := mockTaskStore(t, append(reads[:len(reads):len(reads)], ok)...)
		_, err := peer.PrepareRuntimeGraph(t.Context(), ref, "fixture-owner", stale)
		assertClaimFault(t, err, "VERSION_CONFLICT")
		if len(*seen) != 6 || (*seen)[5].CommandName != "abortTransaction" {
			t.Fatal("a stale expected commit reached the graph target")
		}
	})
}
