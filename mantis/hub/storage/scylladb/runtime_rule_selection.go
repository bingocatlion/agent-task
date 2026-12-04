// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"cmp"
	"context"
	"slices"

	"mantis.local/mantis/hub/storage"
)

type scopedRuntimeRuleSet struct {
	storage.RuleSetSelection
	layer int
}

func authorizeRuntimeRuleScope(ctx context.Context, snap Snapshot, tenant, credential string, scope storage.RuleSetScope) (storage.RuntimeActor, error) {
	actor, _, err := runtimeActor(ctx, snap, scope.Project, credential)
	if err != nil {
		return actor, err
	}
	if scope.Project == "" {
		if !actor.Owner {
			return actor, runtimeFault("FORBIDDEN", "Owner access is required.")
		}
		return actor, nil
	}
	if _, err := projectRecord(ctx, snap, scope.Project); err != nil {
		return actor, err
	}
	if scope.RepositoryID != "" {
		ref := storage.RuntimeRepositoryRef{ProjectKey: storage.ProjectKey{Tenant: tenant, Project: scope.Project}, RepositoryID: scope.RepositoryID}
		return actor, requireRuntimeRepository(ctx, snap, ref)
	}
	return actor, nil
}

func scopedRuntimeRuleSelections(ctx context.Context, snap Snapshot, scope storage.RuleSetScope, slug string) ([]scopedRuntimeRuleSet, error) {
	slugs := []string{slug}
	if slug == "" {
		var err error
		slugs, err = readRuntimeRuleDirectory(ctx, snap)
		if err != nil {
			return nil, err
		}
	}
	var bindings []storage.RuleSetBinding
	if scope.Project != "" {
		var err error
		bindings, err = readRuntimeRuleBindings(ctx, snap, scope.Project)
		if err != nil {
			return nil, err
		}
	}
	var out []scopedRuntimeRuleSet
	for _, slug := range slugs {
		set, err := loadRuntimeRuleSet(ctx, snap, slug)
		if err != nil {
			return nil, err
		}
		out = appendScopedRuntimeRuleSelections(out, scope, set, bindings)
	}
	slices.SortFunc(out, func(a, b scopedRuntimeRuleSet) int {
		return cmp.Or(cmp.Compare(a.layer, b.layer), cmp.Compare(a.Priority, b.Priority), cmp.Compare(a.RuleSet, b.RuleSet))
	})
	return out, nil
}

func appendScopedRuntimeRuleSelections(out []scopedRuntimeRuleSet, scope storage.RuleSetScope, set runtimeRuleSet,
	bindings []storage.RuleSetBinding) []scopedRuntimeRuleSet {
	base := storage.RuleSetSelection{RuleSet: set.Slug, Name: set.Name, Global: set.Global, Release: set.LatestRelease}
	if scope.Project == "" {
		return append(out, scopedRuntimeRuleSet{RuleSetSelection: base})
	}
	if set.LatestRelease == 0 {
		return out
	}
	projectIndex, bound := slices.BinarySearchFunc(bindings, storage.RuleSetBinding{RuleSet: set.Slug}, compareRuntimeRuleBindings)
	if bound {
		layer := 1
		if set.Global {
			layer = 0
		}
		out = append(out, selectRuntimeRuleBinding(base, bindings[projectIndex], layer))
	} else if set.Global {
		out = append(out, scopedRuntimeRuleSet{RuleSetSelection: base})
	}
	if scope.RepositoryID != "" {
		index, bound := slices.BinarySearchFunc(bindings,
			storage.RuleSetBinding{RuleSet: set.Slug, RepositoryID: scope.RepositoryID}, compareRuntimeRuleBindings)
		if bound {
			out = append(out, selectRuntimeRuleBinding(base, bindings[index], 2))
		}
	}
	return out
}

func selectRuntimeRuleBinding(base storage.RuleSetSelection, binding storage.RuleSetBinding, layer int) scopedRuntimeRuleSet {
	base.Priority = binding.Priority
	base.RepositoryID = binding.RepositoryID
	if binding.PinnedRelease != nil {
		base.Release = *binding.PinnedRelease
	}
	return scopedRuntimeRuleSet{RuleSetSelection: base, layer: layer}
}

func publicRuntimeRuleSelections(selected []scopedRuntimeRuleSet) []storage.RuleSetSelection {
	out := make([]storage.RuleSetSelection, len(selected))
	for i, row := range selected {
		out[i] = row.RuleSetSelection
	}
	return out
}

func (s *TenantStore) ReadRuntimeRuleManagement(ctx context.Context, key storage.ProjectKey, credential, repo string) (_ storage.RuleManagement, resultErr error) {
	var out storage.RuleManagement
	scope := storage.RuleSetScope{Project: key.Project, RepositoryID: repo}
	if !validProject(key) || !validRuntimeRuleScope(scope) {
		return out, runtimeFault("VALIDATION", "Supply a valid project and optional repository.")
	}
	snap, err := s.OpenSnapshot(ctx, key.Tenant)
	if err != nil {
		return out, err
	}
	defer snap.finishSnapshotRead(ctx, &resultErr)
	actor, err := authorizeRuntimeRuleScope(ctx, snap, key.Tenant, credential, scope)
	if err != nil {
		return out, err
	}
	selected, err := scopedRuntimeRuleSelections(ctx, snap, scope, "")
	if err != nil {
		return out, err
	}
	out = storage.RuleManagement{PublishedRuleSets: publicRuntimeRuleSelections(selected), EditableRuleSets: []storage.RuleSetSelection{},
		Bindings: []storage.RuleSetBinding{}, Overrides: []storage.RuleOverrideKey{}}
	if !actor.Owner {
		return delegatedRuleManagement(ctx, snap, credential, scope, out)
	}
	editable, err := scopedRuntimeRuleSelections(ctx, snap, storage.RuleSetScope{}, "")
	if err != nil {
		return out, err
	}
	out.EditableRuleSets = publicRuntimeRuleSelections(editable)
	bindings, err := readRuntimeRuleBindings(ctx, snap, key.Project)
	if err != nil {
		return out, err
	}
	for _, binding := range bindings {
		if binding.RepositoryID == repo {
			out.Bindings = append(out.Bindings, binding)
		}
	}
	slices.SortFunc(out.Bindings, func(a, b storage.RuleSetBinding) int {
		return cmp.Or(cmp.Compare(a.Priority, b.Priority), cmp.Compare(a.RuleSet, b.RuleSet))
	})
	project, err := projectRecord(ctx, snap, key.Project)
	if err != nil {
		return out, err
	}
	vars, err := projectRuleVariables(project)
	if err != nil {
		return out, err
	}
	overrides, err := readRuleOverrideRefs(ctx, snap, key.Project, repo)
	if err != nil {
		return out, err
	}
	out.Variables, out.CanEditOverrides = &vars, true
	out.Overrides = append(out.Overrides, overrides...)

	return out, nil
}

func delegatedRuleManagement(ctx context.Context, snap Snapshot, credential string, scope storage.RuleSetScope, out storage.RuleManagement) (storage.RuleManagement, error) {
	access, err := readRuntimeRuleAccess(ctx, snap, scope.Project, credential, storage.CredentialRequestChannel(ctx))
	if err != nil {
		return storage.RuleManagement{}, err
	}
	for _, grant := range access.grants {
		switch grant.Action {
		case storage.EditRuleDraft:
			selected, err := scopedRuntimeRuleSelections(ctx, snap, storage.RuleSetScope{}, grant.ResourceID)
			if err != nil {
				return storage.RuleManagement{}, err
			}
			out.EditableRuleSets = append(out.EditableRuleSets, publicRuntimeRuleSelections(selected)...)
		case storage.EditRuleOverride:
			out.CanEditOverrides = true
		}
	}
	if out.CanEditOverrides {
		refs, err := readRuleOverrideRefs(ctx, snap, scope.Project, scope.RepositoryID)
		if err != nil {
			return storage.RuleManagement{}, err
		}
		out.Overrides = append(out.Overrides, refs...)
	}
	return out, nil
}
