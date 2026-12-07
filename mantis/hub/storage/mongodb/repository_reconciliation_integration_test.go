// SPDX-License-Identifier: GPL-3.0-only
//go:build mongodb_integration

package mongodb

import (
	"context"
	"strings"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

func verifyMongoRepositoryReadback(t *testing.T, writer, peer *Store) {
	t.Run("project creation recovers its original policy after a repository is linked", func(t *testing.T) {
		ctx := t.Context()
		key := storage.ProjectKey{Tenant: "reconciliation", Project: "created-project-recovery"}
		in := storage.ProjectCreationCommand{Project: storage.RuntimeProject{ID: key.Project, UnblockOn: "review"}, RequestID: "create-catalog"}
		binding := mongoReconciliationBinding(key, "after-project")
		original := recoverMongoWorkerResult(t, writer, peer, "project creation", func(s *Store) (storage.RuntimeProject, error) {
			return s.CreateRuntimeProjectWithReceipt(ctx, key, reconciliationOwner, in)
		}, func(_ storage.RuntimeProject) {
			mongoReconciliationLink(t, peer, key, binding)
		})
		func() {
			defer lockMongoReceiptMutation(t, writer, func(ctx context.Context) error {
				return writer.admitTenantWrite(ctx, tenantWriteLane(tenantWriteScope(key.Tenant)))
			})()
			limited, stop := context.WithTimeout(ctx, time.Second)
			defer stop()
			prior, err := peer.CreateRuntimeProjectWithReceipt(limited, key, reconciliationOwner, in)
			if err != nil || prior != original {
				t.Fatalf("tenant lock prevented replay of the original project receipt: %v", err)
			}
			changed := in
			changed.Project.UnblockOn = "done"
			_, err = peer.CreateRuntimeProjectWithReceipt(limited, key, reconciliationOwner, changed)
			assertClaimFault(t, err, "CONFLICT")
		}()
		if original.ID != key.Project || original.UnblockOn != "review" {
			t.Fatal("the original project and dependency policy were not restored")
		}
		repos, err := peer.ListRuntimeRepositories(ctx, key, reconciliationOwner, "")
		if err != nil || len(repos) != 1 || repos[0] != binding.Binding {
			t.Fatalf("recovering the original project changed the later repository: %v", err)
		}
		assertMongoWorkerEventDelta(t, peer, key, 0, 2)
	})
	t.Run("link recovery preserves both independently linked repositories", func(t *testing.T) {
		ctx := t.Context()
		key := reconciliationProject(t, writer, "repository-link-recovery")
		before := mongoPlanControlCursor(t, peer, key)
		first := mongoReconciliationBinding(key, "linked-first")
		second := mongoReconciliationBinding(key, "linked-second")
		original := recoverMongoWorkerResult(t, writer, peer, "repository link", func(s *Store) (storage.RuntimeRepository, error) {
			return s.ApplyRuntimeRepositoryLink(ctx, key, reconciliationOwner, first)
		}, func(_ storage.RuntimeRepository) {
			mongoReconciliationLink(t, peer, key, second)
		})
		verifyMongoReceiptWhileLocked(t, writer, peer, key, original, func(ctx context.Context, changed bool) (storage.RuntimeRepository, error) {
			replay := first
			if changed {
				replay.Binding.Remote = second.Binding.Remote
			}
			return peer.ApplyRuntimeRepositoryLink(ctx, key, reconciliationOwner, replay)
		})
		repos, err := peer.ListRuntimeRepositories(ctx, key, reconciliationOwner, "")
		if err != nil || original != first.Binding || len(repos) != 2 || repos[0] != first.Binding || repos[1] != second.Binding {
			t.Fatalf("recovering the first link changed the current bindings: %v", err)
		}
		assertMongoWorkerEventDelta(t, peer, key, before, 2)
	})
	t.Run("inventory recovery preserves a newer default branch and removed refs", func(t *testing.T) {
		ctx := t.Context()
		key := reconciliationProject(t, writer, "branch-observation-recovery")
		ref := mongoReconciliationLink(t, writer, key, mongoReconciliationBinding(key, "branch-repo"))
		before := mongoPlanControlCursor(t, peer, key)
		in := storage.BranchInventoryCommand{RequestID: "observe-first", DefaultBranch: "main",
			Branches: []storage.RepositoryBranch{{Name: "main", Commit: strings.Repeat("a", 40)}, {Name: "dev/fix", Commit: strings.Repeat("b", 40)}}}
		original := recoverMongoWorkerResult(t, writer, peer, "branch observation", func(s *Store) (storage.RuntimeBranchInventory, error) {
			return s.PublishRuntimeBranchObservation(ctx, ref, reconciliationOwner, in)
		}, func(prior storage.RuntimeBranchInventory) {
			next := storage.BranchInventoryCommand{RequestID: "observe-next", DefaultBranch: "trunk", ExpectedVersion: prior.Version,
				Branches: []storage.RepositoryBranch{{Name: "trunk", Commit: strings.Repeat("c", 40)}}}
			if _, err := peer.PublishRuntimeBranchObservation(ctx, ref, reconciliationOwner, next); err != nil {
				t.Fatal(err)
			}
		})
		verifyMongoReceiptWhileLocked(t, writer, peer, key, original, func(ctx context.Context, changed bool) (storage.RuntimeBranchInventory, error) {
			replay := in
			if changed {
				replay.ExpectedVersion++
			}
			return peer.PublishRuntimeBranchObservation(ctx, ref, reconciliationOwner, replay)
		})
		now, err := peer.ReadRuntimeBranchInventory(ctx, ref, reconciliationOwner)
		if err != nil || original.Version != 1 || original.DefaultBranch != "main" || len(original.Branches) != 2 ||
			now.Version != 2 || now.DefaultBranch != "trunk" || len(now.Branches) != 1 || now.Branches[0].Name != "trunk" {
			t.Fatalf("recovering the first observation changed the newer branches: %v", err)
		}
		assertMongoWorkerEventDelta(t, peer, key, before, 2)
	})
	t.Run("policy recovery never restores a subsequently revoked branch grant", func(t *testing.T) {
		ctx := t.Context()
		key, _, worker := mongoWorkerWriteFixture(t, writer, "ref-recovery")
		ref := mongoReconciliationLink(t, writer, key, mongoReconciliationBinding(key, "protected-repo"))
		branches := []storage.RepositoryBranch{{Name: "main", Commit: strings.Repeat("a", 40)}}
		if _, err := writer.PublishRuntimeBranchInventory(ctx, ref, reconciliationOwner, 0, "main", branches); err != nil {
			t.Fatal(err)
		}
		before := mongoPlanControlCursor(t, peer, key)
		agent := "worker-ref-recovery"
		in := storage.RefPolicyCommand{RequestID: "policy-first", Policy: storage.RuntimeRefPolicy{
			Mode: "restricted", Grants: map[string][]string{agent: {"main"}}}}
		original := recoverMongoWorkerResult(t, writer, peer, "ref policy", func(s *Store) (storage.RuntimeRefPolicy, error) {
			return s.ApplyRuntimeRefPolicy(ctx, ref, reconciliationOwner, in)
		}, func(prior storage.RuntimeRefPolicy) {
			next := storage.RefPolicyCommand{RequestID: "policy-next", Policy: storage.RuntimeRefPolicy{Mode: "restricted", Version: prior.Version}}
			if _, err := peer.ApplyRuntimeRefPolicy(ctx, ref, reconciliationOwner, next); err != nil {
				t.Fatal(err)
			}
		})
		verifyMongoReceiptWhileLocked(t, writer, peer, key, original, func(ctx context.Context, changed bool) (storage.RuntimeRefPolicy, error) {
			replay := in
			if changed {
				replay.Policy.Version++
			}
			return peer.ApplyRuntimeRefPolicy(ctx, ref, reconciliationOwner, replay)
		})
		now, err := peer.ReadRuntimeRefPolicy(ctx, ref, reconciliationOwner)
		if err != nil || original.Version != 1 || len(original.Grants[agent]) != 1 || now.Version != 2 || len(now.Grants) != 0 {
			t.Fatalf("policy recovery changed the newer revocation: %v", err)
		}
		visible, err := peer.ReadRuntimeBranchInventory(ctx, ref, worker)
		if err != nil || len(visible.Branches) != 0 || visible.DefaultBranch != "" {
			t.Fatalf("the revoked Agent regained a protected reference: %v", err)
		}
		assertMongoWorkerEventDelta(t, peer, key, before, 2)
	})
	t.Run("rejected link and inventory commits require explicit retry", func(t *testing.T) {
		ctx := t.Context()
		key := reconciliationProject(t, writer, "repository-commit-rejected")
		before := mongoPlanControlCursor(t, peer, key)
		binding := mongoReconciliationBinding(key, "link-rejected")
		stop := rejectPlanControlCommit(t, writer)
		unconfirmed, err := writer.ApplyRuntimeRepositoryLink(ctx, key, reconciliationOwner, binding)
		stop()
		assertClaimFault(t, err, "COMMIT_UNKNOWN")
		repos, err := peer.ListRuntimeRepositories(ctx, key, reconciliationOwner, "")
		if err != nil || len(repos) != 0 || unconfirmed.ID != "" {
			t.Fatalf("unconfirmed link exposed a pending binding: %v", err)
		}
		assertMongoWorkerEventDelta(t, peer, key, before, 0)
		ref := mongoReconciliationLink(t, peer, key, binding)
		in := storage.BranchInventoryCommand{RequestID: "observe-rejected", DefaultBranch: "main",
			Branches: []storage.RepositoryBranch{{Name: "main", Commit: strings.Repeat("a", 40)}}}
		stop = rejectPlanControlCommit(t, writer)
		pending, err := writer.PublishRuntimeBranchObservation(ctx, ref, reconciliationOwner, in)
		stop()
		assertClaimFault(t, err, "COMMIT_UNKNOWN")
		now, err := peer.ReadRuntimeBranchInventory(ctx, ref, reconciliationOwner)
		if err != nil || pending.Version != 0 || now.Version != 0 {
			t.Fatalf("unconfirmed observation exposed a branch update: %v", err)
		}
		assertMongoWorkerEventDelta(t, peer, key, before, 1)
		published, err := peer.PublishRuntimeBranchObservation(ctx, ref, reconciliationOwner, in)
		if err != nil || published.Version != 1 {
			t.Fatalf("explicit retry could not publish the original observation: %v", err)
		}
		assertMongoWorkerEventDelta(t, peer, key, before, 2)
	})
}

func mongoReconciliationBinding(key storage.ProjectKey, id string) storage.RepositoryLinkCommand {
	return storage.RepositoryLinkCommand{RequestID: "link-" + id, Binding: storage.RuntimeRepository{
		Project: key.Project, ID: id, OpenSpecRoot: "openspec", Remote: "github.com/example/" + id,
	}}
}

func mongoReconciliationLink(t *testing.T, store *Store, key storage.ProjectKey, cmd storage.RepositoryLinkCommand) storage.RuntimeRepositoryRef {
	t.Helper()
	linked, err := store.ApplyRuntimeRepositoryLink(t.Context(), key, reconciliationOwner, cmd)
	if err != nil || linked.ID != cmd.Binding.ID {
		t.Fatalf("could not establish the requested repository binding: %v", err)
	}
	return storage.RuntimeRepositoryRef{ProjectKey: key, RepositoryID: linked.ID}
}
