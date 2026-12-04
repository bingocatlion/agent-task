// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"slices"

	"mantis.local/mantis/hub/storage"
)

// ReadRuntimeRuleRendering resolves published rules, task labels and the visible
// repository context from one tenant snapshot.
func (s *TenantStore) ReadRuntimeRuleRendering(ctx context.Context, key storage.ProjectKey, credential, repo, task, target string) (
	_ storage.RuntimeRuleRendering, resultErr error,
) {
	var out storage.RuntimeRuleRendering
	scope := storage.RuleSetScope{Project: key.Project, RepositoryID: repo}
	if !validProject(key) || !validRuntimeRuleScope(scope) || (task != "" && !storage.ValidRuntimeIdentifier(task)) ||
		(target != "codex" && target != "claude" && target != "cursor") {
		return out, runtimeFault("VALIDATION", "Supply a project, optional repository and task, and supported rule target.")
	}
	snap, err := s.OpenSnapshot(ctx, key.Tenant)
	if err != nil {
		return out, err
	}
	defer snap.finishSnapshotRead(ctx, &resultErr)
	actor, _, err := runtimeActor(ctx, snap, key.Project, credential)
	if err != nil {
		return out, err
	}
	project, err := projectRecord(ctx, snap, key.Project)
	if err != nil {
		return out, err
	}
	return readRuntimeRuleRendering(ctx, snap, key, actor, project, repo, task, target)
}

func readRuntimeRuleRendering(ctx context.Context, snap Snapshot, key storage.ProjectKey, actor storage.RuntimeActor,
	project runtimeProject, repo, task, target string) (storage.RuntimeRuleRendering, error) {
	var out storage.RuntimeRuleRendering
	scope := storage.RuleSetScope{Project: key.Project}
	selectedRepo, labels, err := runtimeRuleTaskScope(ctx, snap, key.Project, repo, task)
	if err != nil {
		return out, err
	}
	if selectedRepo != "" {
		ref := storage.RuntimeRepositoryRef{ProjectKey: key, RepositoryID: selectedRepo}
		out.DefaultBranch, err = runtimeRuleDefaultBranch(ctx, snap, ref, actor)
		if err != nil {
			return storage.RuntimeRuleRendering{}, err
		}
	}
	scope.RepositoryID = selectedRepo
	out.Variables, err = projectRuleVariables(project)
	if err != nil {
		return storage.RuntimeRuleRendering{}, err
	}
	out.LegacyRules, err = readRuntimeLegacyRules(ctx, snap, key.Project)
	if err != nil {
		return storage.RuntimeRuleRendering{}, err
	}
	out.Blocks, err = readRuntimeRuleRenderingBlocks(ctx, snap, scope, target, labels)
	if err != nil {
		return storage.RuntimeRuleRendering{}, err
	}
	return out, nil
}

func runtimeRuleTaskScope(ctx context.Context, snap Snapshot, project, repo, task string) (string, []string, error) {
	if task == "" {
		return repo, nil, nil
	}
	row, err := loadTaskRecord(ctx, snap, project, task)
	if err != nil {
		return "", nil, err
	}
	if row.Change == "" {
		return repo, row.Labels, nil
	}
	plan, found, err := record[runtimePlan](ctx, snap, runtimePlanKey(project, row.Change))
	if err != nil {
		return "", nil, err
	}
	if !found || plan.Change != row.Change || (plan.RepositoryID != "" && !storage.ValidRuntimeIdentifier(plan.RepositoryID)) {
		return "", nil, ErrNodeIntegrity
	}
	if plan.RepositoryID == "" {
		return repo, row.Labels, nil
	}
	if repo != "" && repo != plan.RepositoryID {
		return "", nil, runtimeFault("VALIDATION", "The selected task belongs to a different repository.")
	}
	return plan.RepositoryID, row.Labels, nil
}

func runtimeRuleDefaultBranch(ctx context.Context, snap Snapshot, ref storage.RuntimeRepositoryRef, actor storage.RuntimeActor) (string, error) {
	if err := requireRuntimeRepository(ctx, snap, ref); err != nil {
		return "", err
	}
	access, err := readRuntimeRefAccess(ctx, snap, ref, actor)
	if err != nil {
		return "", err
	}
	inventory, err := readRuntimeBranchInventory(ctx, snap, ref)
	if err != nil || !access.allows(inventory.DefaultBranch) {
		return "", err
	}
	return inventory.DefaultBranch, nil
}

func readRuntimeRuleRenderingBlocks(ctx context.Context, snap Snapshot, scope storage.RuleSetScope, target string, labels []string) ([]storage.RuntimeRuleBlock, error) {
	selected, err := scopedRuntimeRuleSelections(ctx, snap, scope, "")
	if err != nil {
		return nil, err
	}
	var general, client, task []storage.RuntimeRuleBlock
	for _, selection := range selected {
		set, err := loadRuntimeRuleSet(ctx, snap, selection.RuleSet)
		if err != nil {
			return nil, err
		}
		release, err := loadRuntimeRuleRelease(ctx, snap, set, selection.Release)
		if err != nil {
			return nil, err
		}
		refs := slices.DeleteFunc(slices.Clone(release.Files), func(ref runtimeRuleFileRef) bool {
			return (ref.Target != "all" && ref.Target != target) || (len(labels) == 0 && ref.Selector != "[]")
		})
		files, err := readRuntimeRuleFiles(ctx, snap, set.Slug, refs)
		if err != nil {
			return nil, err
		}
		for _, file := range files {
			block := storage.RuntimeRuleBlock{File: file, Selection: selection.RuleSetSelection, Layer: selection.layer, Defaults: release.Defaults}
			switch {
			case len(file.AppliesToLabels) > 0:
				if slices.ContainsFunc(file.AppliesToLabels, func(label string) bool { return slices.Contains(labels, label) }) {
					task = append(task, block)
				}
			case file.Target != "all":
				client = append(client, block)
			default:
				general = append(general, block)
			}
		}
	}
	overrides, err := readEffectiveRuleOverrides(ctx, snap, scope, target)
	if err != nil {
		return nil, err
	}
	return slices.Concat(general, client, overrides, task), nil
}
