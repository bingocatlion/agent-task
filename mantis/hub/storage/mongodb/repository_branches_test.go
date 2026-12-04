// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"slices"
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/hub/storage"
)

func TestMongoBranchInventoryPublishesCompleteVersion(t *testing.T) {
	// given
	ref, binding := repositoryBranchFixture()
	head := strings.Repeat("a", 40)
	branches := []storage.RepositoryBranch{{Name: "main", Commit: head}, {Name: "dev/fix", Commit: strings.Repeat("b", 40)}}
	ok := mongoWriteAccepted()
	store, commands := mockTaskStore(t, append(ownerReviewFence(), findTasksReply(repositoryCollection, binding),
		findTasksReply("repository_branch_inventories"), ok, ok)...)

	// when
	published, err := store.PublishRuntimeBranchInventory(t.Context(), ref, "fixture-owner", 0, "main", branches)

	// then
	if err != nil || published.Version != 1 || published.DefaultBranch != "main" || len(published.Branches) != 2 ||
		published.Branches[0] != branches[1] || published.Branches[1] != branches[0] ||
		published.ObservedAt == nil || !published.ObservedAt.Equal(claimTime) || len(*commands) != 7 {
		t.Fatalf("first observation did not publish the complete ordered branch inventory: %+v (%v)", published, err)
	}
	if !slices.Equal(branches, []storage.RepositoryBranch{{Name: "main", Commit: head}, {Name: "dev/fix", Commit: strings.Repeat("b", 40)}}) {
		t.Fatal("publication mutated the caller's observation")
	}
	saved := mongoUpdateFields(t, (*commands)[5].Command).Lookup("$set").Document()
	if saved.Lookup("version").AsInt64() != 1 || saved.Lookup("default_branch").StringValue() != "main" ||
		(*commands)[6].CommandName != "commitTransaction" {
		t.Fatal("the default branch, heads and version did not commit together")
	}

	t.Run("old observer cannot replace the latest inventory", func(t *testing.T) {
		row := bson.M{"_id": binding.ID, "version": int64(1), "default_branch": "main", "branches": published.Branches, "observed_at": claimTime}
		peer, seen := mockTaskStore(t, append(ownerReviewFence(), findTasksReply(repositoryCollection, binding),
			findTasksReply("repository_branch_inventories", row), ok)...)
		_, err := peer.PublishRuntimeBranchInventory(t.Context(), ref, "fixture-owner", 0, "", []storage.RepositoryBranch{})
		assertClaimFault(t, err, "VERSION_CONFLICT")
		if len(*seen) != 6 || (*seen)[5].CommandName != "abortTransaction" {
			t.Fatal("stale observation entered the publication path")
		}
	})

	t.Run("new observation replaces default, deleted branches and head together", func(t *testing.T) {
		row := bson.M{"_id": binding.ID, "version": int64(1), "default_branch": "main", "branches": published.Branches, "observed_at": claimTime}
		peer, seen := mockTaskStore(t, append(ownerReviewFence(), findTasksReply(repositoryCollection, binding),
			findTasksReply("repository_branch_inventories", row), ok, ok, ok)...)
		rewritten := []storage.RepositoryBranch{{Name: "trunk", Commit: strings.Repeat("c", 40)}}
		next, err := peer.PublishRuntimeBranchInventory(t.Context(), ref, "fixture-owner", 1, "trunk", rewritten)
		if err != nil || next.Version != 2 || next.DefaultBranch != "trunk" || !slices.Equal(next.Branches, rewritten) {
			t.Fatalf("complete replacement did not publish version 2: %+v (%v)", next, err)
		}
		if len(*seen) != 8 || (*seen)[6].Command.Lookup("delete").StringValue() != graphTargetCollection ||
			(*seen)[5].Command.Lookup("txnNumber").AsInt64() != (*seen)[6].Command.Lookup("txnNumber").AsInt64() ||
			(*seen)[7].CommandName != "commitTransaction" {
			t.Fatal("targets of deleted branches must be pruned in the inventory transaction")
		}
	})
}

// TestMongoKeyedBranchInventory keeps the receipt, version and event in the same transaction.
func TestMongoKeyedBranchInventory(t *testing.T) {
	ctx := t.Context()
	ref, binding := repositoryBranchFixture()
	in := storage.BranchInventoryCommand{RequestID: "branch-original", DefaultBranch: "main",
		Branches: []storage.RepositoryBranch{{Name: "main", Commit: strings.Repeat("a", 40)}}}
	ok := mongoWriteAccepted()
	authority := append(ownerReviewFence(), findTasksReply(repositoryCollection, binding))
	replies := append(slices.Clone(authority), findTasksReply(receiptCollection), findTasksReply(repositoryBranchCollection), ok, ok, ok, ok, ok)
	writer, seen := mockTaskStore(t, replies...)
	published, err := writer.PublishRuntimeBranchObservation(ctx, ref, "fixture-owner", in)
	if err != nil || published.Version != 1 || len(*seen) != len(replies) {
		t.Fatalf("keyed observation did not commit: %+v %v", published, err)
	}
	receipt := handoffReceiptFromInsert[taskResultReceipt](t, (*seen)[len(authority)+3].Command)
	if receipt.ID.Kind != storage.BranchInventoryKind || (*seen)[len(replies)-1].CommandName != "commitTransaction" {
		t.Fatal("the keyed observation did not commit a branch receipt")
	}
	peer, replay := mockTaskStore(t, append(slices.Clone(authority), findTasksReply(receiptCollection, receipt), ok)...)
	got, err := peer.PublishRuntimeBranchObservation(ctx, ref, "fixture-owner", in)
	if err != nil || got.Version != published.Version || got.ObservedAt == nil || !got.ObservedAt.Equal(*published.ObservedAt) ||
		!slices.Equal(got.Branches, published.Branches) || len(*replay) != len(authority)+2 {
		t.Fatalf("peer did not replay the original observation: %+v %v", got, err)
	}
}

func repositoryBranchFixture() (storage.RuntimeRepositoryRef, repositoryBinding) {
	id := repositoryID{Scope: keyForProject(claimProject), Repo: "repo-1"}
	return storage.RuntimeRepositoryRef{ProjectKey: claimProject, RepositoryID: id.Repo},
		repositoryBinding{ID: id, Remote: "github.com/example/sample", OpenSpecRoot: "openspec"}
}

func TestMongoBranchInventoryFiltersDefaultAndRevokedBranches(t *testing.T) {
	// given
	ref, binding := repositoryBranchFixture()
	allowed := storage.RepositoryBranch{Name: "dev/fix", Commit: strings.Repeat("b", 40)}
	main := storage.RepositoryBranch{Name: "main", Commit: strings.Repeat("a", 40)}
	row := bson.M{"_id": binding.ID, "version": int64(4), "default_branch": "main",
		"branches": []storage.RepositoryBranch{allowed, main}, "observed_at": claimTime}
	policy := bson.M{"_id": binding.ID, "version": int64(2), "mode": "restricted",
		"grants": bson.A{bson.M{"agent": "agent", "branches": bson.A{"dev/fix"}}}}
	authority := append(claimFenceReplies()[:3:3], findTasksReply(projectCollection, projectState{ID: binding.ID.Scope}),
		findTasksReply(repositoryCollection, binding), findTasksReply("repository_branch_inventories", row))
	ok := mongoWriteAccepted()
	store, _ := mockTaskStore(t, append(authority[:len(authority):len(authority)], findTasksReply("repository_ref_policies", policy), ok)...)

	// when
	view, err := store.ReadRuntimeBranchInventory(t.Context(), ref, "fixture-worker")

	// then
	if err != nil || view.Version != 4 || view.DefaultBranch != "" || !slices.Equal(view.Branches, []storage.RepositoryBranch{allowed}) {
		t.Fatalf("restricted reader saw ungranted branch metadata: %+v (%v)", view, err)
	}

	t.Run("next read after ref access removal", func(t *testing.T) {
		revoked := bson.M{"_id": binding.ID, "version": int64(3), "mode": "restricted", "grants": bson.A{}}
		peer, _ := mockTaskStore(t, append(authority[:len(authority):len(authority)], findTasksReply("repository_ref_policies", revoked), ok)...)
		out, err := peer.ReadRuntimeBranchInventory(t.Context(), ref, "fixture-worker")
		if err != nil || out.Version != 4 || out.DefaultBranch != "" || out.Branches == nil || len(out.Branches) != 0 {
			t.Fatalf("revoked reader received protected refs: %+v (%v)", out, err)
		}
	})
}

func TestMongoRefPolicyPublishesGrantsAndProjectEvent(t *testing.T) {
	// given
	ref, binding := repositoryBranchFixture()
	allowed := grantID{Tenant: ref.Tenant, Project: ref.Project, Actor: "agent"}
	prior := bson.M{"_id": binding.ID, "version": int64(2), "mode": "project", "grants": bson.A{}}
	input := storage.RuntimeRefPolicy{Version: 2, Mode: "restricted", Grants: map[string][]string{"agent": {"main", "dev/fix"}}}
	reads := append(ownerReviewFence(), findTasksReply(repositoryCollection, binding), findTasksReply("repository_ref_policies", prior))
	ok := mongoWriteAccepted()
	replies := append(reads[:len(reads):len(reads)], findTasksReply(grantCollection, bson.M{"_id": allowed}), ok, ok, ok, ok)
	store, commands := mockTaskStore(t, replies...)

	// when
	published, err := store.ReplaceRuntimeRefPolicy(t.Context(), ref, "fixture-owner", input)

	// then
	if err != nil || published.Version != 3 || published.Mode != "restricted" ||
		!slices.Equal(published.Grants["agent"], []string{"dev/fix", "main"}) || len(*commands) != 10 {
		t.Fatalf("policy replacement did not publish the current grants: %+v (%v)", published, err)
	}
	event := handoffReceiptFromInsert[eventDocument](t, (*commands)[8].Command)
	if event.Value.Kind != "repository.refs.permission" || event.Value.Status != "restricted" || event.ID.Scope != binding.ID.Scope ||
		(*commands)[6].Command.Lookup("txnNumber").AsInt64() != (*commands)[8].Command.Lookup("txnNumber").AsInt64() ||
		(*commands)[9].CommandName != "commitTransaction" {
		t.Fatal("policy and scoped audit event must commit together")
	}
	t.Run("foreign Agent cannot be granted", func(t *testing.T) {
		foreign, seen := mockTaskStore(t, append(reads[:len(reads):len(reads)], findTasksReply(grantCollection), ok)...)
		_, err := foreign.ReplaceRuntimeRefPolicy(t.Context(), ref, "fixture-owner", input)
		assertClaimFault(t, err, "VALIDATION")
		if len(*seen) != 7 || (*seen)[6].CommandName != "abortTransaction" {
			t.Fatal("invalid grant reached a policy write")
		}
	})
}

func TestMongoRefPolicyOnlyOwnerReadsFullGrantSet(t *testing.T) {
	ref, binding := repositoryBranchFixture()
	project := findTasksReply(projectCollection, projectState{ID: binding.ID.Scope})
	policy := bson.M{"_id": binding.ID, "version": int64(3), "mode": "restricted",
		"grants": bson.A{bson.M{"agent": "agent", "branches": bson.A{"dev/fix", "main"}}}}
	ok := mongoWriteAccepted()
	store, _ := mockTaskStore(t, append(ownerReviewFence()[:2:2], project, findTasksReply(repositoryCollection, binding),
		findTasksReply("repository_ref_policies", policy), ok)...)
	out, err := store.ReadRuntimeRefPolicy(t.Context(), ref, "fixture-owner")
	if err != nil || out.Version != 3 || !slices.Equal(out.Grants["agent"], []string{"dev/fix", "main"}) {
		t.Fatalf("Owner did not receive the entire policy: %+v (%v)", out, err)
	}

	worker, seen := mockTaskStore(t, append(claimFenceReplies()[:3:3], project, ok)...)
	out, err = worker.ReadRuntimeRefPolicy(t.Context(), ref, "fixture-worker")
	assertClaimFault(t, err, "FORBIDDEN")
	if out.Version != 0 || len(out.Grants) != 0 || len(*seen) != 5 || (*seen)[4].CommandName != "abortTransaction" {
		t.Fatal("non-Owner entered the grant listing path")
	}
}

func TestMongoKeyedRefPolicyReplaysWithoutWriting(t *testing.T) {
	ctx := t.Context()
	ref, binding := repositoryBranchFixture()
	command := storage.RefPolicyCommand{RequestID: "policy-original",
		Policy: storage.RuntimeRefPolicy{Mode: "restricted"}}
	authority := append(ownerReviewFence(), findTasksReply(repositoryCollection, binding))
	ok := mongoWriteAccepted()
	writes := append(slices.Clone(authority), findTasksReply(receiptCollection),
		findTasksReply(repositoryRefPolicyCollection), ok, ok, ok, ok, ok)
	writer, commands := mockTaskStore(t, writes...)
	policy, err := writer.ApplyRuntimeRefPolicy(ctx, ref, "fixture-owner", command)
	if err != nil || policy.Version != 1 || policy.Grants == nil || len(*commands) != len(writes) {
		t.Fatalf("keyed policy did not commit: %+v %v", policy, err)
	}
	eventCommand := (*commands)[len(writes)-3].Command
	receiptCommand := (*commands)[len(writes)-2].Command
	receipt := handoffReceiptFromInsert[taskResultReceipt](t, receiptCommand)
	if receipt.ID.Kind != storage.RefPolicyKind ||
		eventCommand.Lookup("txnNumber").AsInt64() != receiptCommand.Lookup("txnNumber").AsInt64() ||
		(*commands)[len(writes)-1].CommandName != "commitTransaction" {
		t.Fatal("ref policy audit and receipt must use the transaction that commits the grant set")
	}
	peer, reads := mockTaskStore(t, append(slices.Clone(authority), findTasksReply(receiptCollection, receipt), ok)...)
	got, err := peer.ApplyRuntimeRefPolicy(ctx, ref, "fixture-owner", command)
	if err != nil || got.Version != policy.Version || got.Mode != policy.Mode || got.Grants == nil || len(*reads) != len(authority)+2 {
		t.Fatalf("peer did not replay the original policy without publishing it: %+v %v", got, err)
	}
}
