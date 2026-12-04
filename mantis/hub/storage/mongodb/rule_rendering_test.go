// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"slices"
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/hub/storage"
)

func TestMongoRuleRenderingOrdersClientOverrideAndTaskLabelLayers(t *testing.T) {
	p, scope, repo, sets, _ := ruleCatalogFixture()
	set := sets[1]
	_, _, label := ruleDraftFixture()
	plain := label
	plain.ID.File.Target, plain.Value.Target = "all", "all"
	plain.ID.File.Selector, plain.Value.AppliesToLabels = "[]", nil
	client := label
	client.ID.File.Selector, client.Value.AppliesToLabels = "[]", nil
	receipt := ruleReleaseDocument{ID: ruleReleaseID{Set: set.ID, Release: set.LatestRelease}, Request: "active",
		Fingerprint: strings.Repeat("a", 64), Defaults: `{"mode":"published"}`, FileCount: 3,
		Value: storage.RuleSetRelease{RuleSet: set.ID.Slug, Release: set.LatestRelease, Author: set.Author, CreatedAt: set.CreatedAt}}
	ref := func(file ruleFileDocument) ruleReleaseFile {
		return ruleReleaseFile{ID: ruleReleaseFileID{Release: receipt.ID, Path: file.ID.File.Path,
			Target: file.ID.File.Target, Selector: file.ID.File.Selector}, Version: file.ID.Version}
	}
	task := claimFixtureRow("check-code", "todo")
	task.Value.Change = "review-change"
	task.Value.Labels = []string{"review"}
	inventory := repositoryBranchInventory{ID: repo.ID, DefaultBranch: "main", Version: 1, ObservedAt: claimTime,
		Branches: []storage.RepositoryBranch{{Name: "main", Commit: strings.Repeat("c", 40)}}}
	policy := bson.M{"_id": repo.ID, "version": int64(1), "mode": "restricted",
		"grants": bson.A{bson.M{"agent": "agent", "branches": bson.A{"dev"}}}}
	template := false
	overrideID := ruleOverrideID{Scope: p, Repository: scope.RepositoryID, Path: label.ID.File.Path, Target: "codex"}
	override := ruleOverrideDocument{ID: overrideID, Author: "owner", ModifiedAt: claimTime, Version: 1,
		Value: storage.RuleOverride{Version: 1, RuleOverrideInput: storage.RuleOverrideInput{Project: p.Project, RepositoryID: scope.RepositoryID,
			LogicalPath: overrideID.Path, Target: overrideID.Target, MergeMode: "remove", Template: &template}}}
	project := projectState{ID: p, RuleVars: &ruleVariableState{Raw: `{"mode":"project"}`, Name: "Review", Revision: 1}}
	prefix := append(ruleCatalogReader(p)[:3:3], findTasksReply(projectCollection, project), findTasksReply(taskCollection, task),
		findTasksReply(planCollection, planBinding{RepositoryID: repo.ID.Repo, SourceSHA256: strings.Repeat("d", 64)}),
		findTasksReply(repositoryCollection, repo))
	replies := append(slices.Clone(prefix), findTasksReply(repositoryRefPolicyCollection, policy), findTasksReply(repositoryBranchCollection, inventory),
		findTasksReply(legacyRuleBindingCollection), findTasksReply(ruleSetBindingCollection), findTasksReply(ruleSetCollection, set),
		findTasksReply(ruleReleaseCollection, receipt), findTasksReply(ruleReleaseFileCollection, ref(plain), ref(label), ref(client)),
		findTasksReply(ruleFileCollection, plain), findTasksReply(ruleFileCollection, label), findTasksReply(ruleFileCollection, client),
		findTasksReply(ruleOverrideCollection, override), mongoWriteAccepted())
	store, seen := mockTaskStore(t, replies...)
	got, err := store.ReadRuntimeRuleRendering(t.Context(), claimProject, "fixture-worker", "", task.ID.Task, "codex")
	if err != nil || len(got.Blocks) != 4 || got.Blocks[0].File.Target != "all" || got.Blocks[1].File.Target != "codex" ||
		got.Blocks[2].Layer != 3 || got.Blocks[2].File.MergeMode != "remove" || len(got.Blocks[3].File.AppliesToLabels) != 1 ||
		got.DefaultBranch != "" || got.Variables.Name != "Review" || got.Variables.Variables["mode"] != "project" ||
		len(*seen) != len(replies) || (*seen)[18].CommandName != "commitTransaction" {
		t.Fatalf("wrong rules for task and repository: %+v (%v), commands %d", got, err, len(*seen))
	}
	if got.Blocks[0].Defaults != receipt.Defaults || got.Blocks[0].Selection.Release != receipt.ID.Release ||
		got.Blocks[2].Selection.RepositoryID != repo.ID.Repo {
		t.Fatal("rendering discarded frozen variables or source metadata")
	}
	t.Run("explicit unrelated repository cannot replace the task source", func(t *testing.T) {
		peer, seen := mockTaskStore(t, append(slices.Clone(prefix), mongoWriteAccepted())...)
		got, err := peer.ReadRuntimeRuleRendering(t.Context(), claimProject, "fixture-worker", "unrelated", task.ID.Task, "codex")
		assertClaimFault(t, err, "VALIDATION")
		if len(got.Blocks) != 0 || len(*seen) != 8 || (*seen)[7].CommandName != "abortTransaction" {
			t.Fatal("unrelated repository fetched rule contents")
		}
	})
	t.Run("current branch grant and task labels determine visible rules", func(t *testing.T) {
		other := task
		other.Value.Labels = []string{"docs"}
		allowed := bson.M{"_id": repo.ID, "version": 2, "mode": "restricted",
			"grants": bson.A{bson.M{"agent": "agent", "branches": bson.A{"main"}}}}
		replies := slices.Clone(replies)
		replies[4] = findTasksReply(taskCollection, other)
		replies[7] = findTasksReply(repositoryRefPolicyCollection, allowed)
		replies[17] = findTasksReply(ruleOverrideCollection)
		peer, seen := mockTaskStore(t, replies...)
		got, err := peer.ReadRuntimeRuleRendering(t.Context(), claimProject, "fixture-worker", "", other.ID.Task, "claude")
		if err != nil || got.DefaultBranch != "main" || len(got.Blocks) != 1 || got.Blocks[0].File.Target != "all" ||
			len(*seen) != len(replies) || (*seen)[18].CommandName != "commitTransaction" {
			t.Fatalf("wrong rules or branch for a changed target: %+v (%v)", got, err)
		}
	})
	t.Run("repository rule from another project fails the whole read", func(t *testing.T) {
		foreign := override
		foreign.ID.Scope.Tenant = "foreign"
		replies := append(slices.Clone(replies[:17]), findTasksReply(ruleOverrideCollection, foreign), mongoWriteAccepted())
		peer, seen := mockTaskStore(t, replies...)
		got, err := peer.ReadRuntimeRuleRendering(t.Context(), claimProject, "fixture-worker", "", task.ID.Task, "codex")
		if err == nil || got.Blocks != nil || got.DefaultBranch != "" || len(*seen) != len(replies) ||
			(*seen)[18].CommandName != "abortTransaction" {
			t.Fatal("invalid scope returned partial rule inputs")
		}
	})
	t.Run("failed snapshot stages never expose partial rules", func(t *testing.T) {
		fail := bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: 2}}
		for _, i := range []int{3, 4, 5, 7, 8, 9, 10, 12, 13, 17} {
			replies := append(slices.Clone(replies[:i]), fail, mongoWriteAccepted())
			peer, seen := mockTaskStore(t, replies...)
			got, err := peer.ReadRuntimeRuleRendering(t.Context(), claimProject, "fixture-worker", "", task.ID.Task, "codex")
			if err == nil || got.Blocks != nil || got.Variables.Project != "" || len(*seen) != len(replies) ||
				(*seen)[len(*seen)-1].CommandName != "abortTransaction" {
				t.Fatalf("failed storage operation %d exposed data: %+v (%v)", i, got, err)
			}
		}
	})
}

func TestMongoRuleRenderingProjectOnlyAndUnboundRepository(t *testing.T) {
	p, scope, _, _, _ := ruleCatalogFixture()
	ok := mongoWriteAccepted()
	t.Run("project only renders defaults without repository access", func(t *testing.T) {
		replies := append(ruleCatalogReader(p), findTasksReply(legacyRuleBindingCollection),
			findTasksReply(ruleSetBindingCollection), findTasksReply(ruleSetCollection), findTasksReply(ruleOverrideCollection), ok)
		peer, seen := mockTaskStore(t, replies...)
		got, err := peer.ReadRuntimeRuleRendering(t.Context(), claimProject, "fixture-worker", "", "", "cursor")
		if err != nil || len(got.Blocks) != 0 || got.DefaultBranch != "" || got.Variables.Name != p.Project ||
			len(*seen) != len(replies) || (*seen)[8].CommandName != "commitTransaction" {
			t.Fatalf("failed to render project without a repository: %+v (%v)", got, err)
		}
	})
	t.Run("unbound repository cannot render", func(t *testing.T) {
		replies := append(ruleCatalogReader(p), findTasksReply(repositoryCollection), ok)
		peer, seen := mockTaskStore(t, replies...)
		_, err := peer.ReadRuntimeRuleRendering(t.Context(), claimProject, "fixture-worker", scope.RepositoryID, "", "codex")
		assertClaimFault(t, err, "NOT_FOUND")
		if len(*seen) != len(replies) || (*seen)[5].CommandName != "abortTransaction" {
			t.Fatal("unbound repository reached rule rendering")
		}
	})
	t.Run("unsupported target never reaches the database", func(t *testing.T) {
		peer, seen := mockTaskStore(t)
		_, err := peer.ReadRuntimeRuleRendering(t.Context(), claimProject, "fixture-worker", "", "", "unknown")
		assertClaimFault(t, err, "VALIDATION")
		if len(*seen) != 0 {
			t.Fatal("invalid target caused database work")
		}
	})
}
