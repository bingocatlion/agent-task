// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"cmp"
	"context"
	"slices"

	"mantis.local/mantis/hub/storage"
)

const ruleBindingFamily = "rule-set-bindings"

func runtimeRuleBindingsKey(project string) string { return ruleBindingFamily + "/" + project }

func compareRuntimeRuleBindings(a, b storage.RuleSetBinding) int {
	return cmp.Or(cmp.Compare(a.RuleSet, b.RuleSet), cmp.Compare(a.RepositoryID, b.RepositoryID))
}

func validRuntimeRuleScope(scope storage.RuleSetScope) bool {
	return (scope.Project == "" || storage.ValidRuntimeIdentifier(scope.Project)) &&
		(scope.RepositoryID == "" || (scope.Project != "" && storage.ValidRuntimeIdentifier(scope.RepositoryID)))
}

func validRuntimeRuleBindings(project string, rows []storage.RuleSetBinding) bool {
	if !storage.ValidRuntimeIdentifier(project) || len(rows) == 0 {
		return false
	}
	for i, row := range rows {
		if row.Project != project || !storage.ValidRuntimeIdentifier(row.RuleSet) || row.Expected != nil || row.RequestID != "" ||
			!validRuntimeRuleScope(storage.RuleSetScope{Project: row.Project, RepositoryID: row.RepositoryID}) ||
			(row.PinnedRelease != nil && *row.PinnedRelease < 1) ||
			(i > 0 && compareRuntimeRuleBindings(rows[i-1], row) >= 0) {
			return false
		}
	}
	return true
}

func readRuntimeRuleBindings(ctx context.Context, snap Snapshot, project string) ([]storage.RuleSetBinding, error) {
	rows, found, err := record[[]storage.RuleSetBinding](ctx, snap, runtimeRuleBindingsKey(project))
	if err == nil && found && !validRuntimeRuleBindings(project, rows) {
		return nil, ErrNodeIntegrity
	}
	return rows, err
}

func equalRulePins(a, b *int) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

func (s *TenantStore) SetRuntimeRuleBinding(ctx context.Context, tenant, credential string, in storage.RuleSetBinding, remove bool) (storage.RuleSetBinding, error) {
	var empty storage.RuleSetBinding
	key := storage.ProjectKey{Tenant: tenant, Project: in.Project}
	if !validProject(key) || !storage.ValidRuntimeIdentifier(in.RuleSet) ||
		!validRuntimeRuleScope(storage.RuleSetScope{Project: in.Project, RepositoryID: in.RepositoryID}) ||
		(in.PinnedRelease != nil && *in.PinnedRelease < 1) {
		return empty, runtimeFault("VALIDATION", "Supply a rule set, project, optional repository and positive pinned release.")
	}
	plan := func(tx *runtimeMutation, receipts runtimeKeyedReceipts[storage.CommandKey]) (storage.RuleSetBinding, error) {
		project, err := ownerProject(ctx, tx.snapshot, key, credential)
		if err != nil {
			return empty, err
		}
		set, err := loadRuntimeRuleSet(ctx, tx.snapshot, in.RuleSet)
		if err != nil {
			return empty, err
		}
		if in.RepositoryID != "" {
			if err := requireRuntimeRepository(ctx, tx.snapshot, storage.RuntimeRepositoryRef{ProjectKey: key, RepositoryID: in.RepositoryID}); err != nil {
				return empty, err
			}
		}
		return in.Record(ctx, receipts, remove, func() (storage.RuleSetBinding, error) {
			return in.BindingValue(), tx.changeRuntimeRuleBinding(ctx, project, set, in, remove)
		})
	}
	out, err := runRuntimeKeyedCommand(ctx, s, tenant, in.RequestID, credentialReceiptKey, plan)
	if in.RequestID != "" {
		return out, reconcileRuleMutation(err, "Replay the original binding request with the same identifier and parameters to reconcile the result.")
	}
	return out, reconcileRuleMutation(err, "Read the current binding before retrying this edit.")
}

func (tx *runtimeMutation) changeRuntimeRuleBinding(ctx context.Context, project runtimeProject, set runtimeRuleSet, in storage.RuleSetBinding, remove bool) error {
	bindings, err := readRuntimeRuleBindings(ctx, tx.snapshot, in.Project)
	if err != nil {
		return err
	}
	index, exists := slices.BinarySearchFunc(bindings, in, compareRuntimeRuleBindings)
	if expected := in.Expected; expected != nil && (expected.Exists != exists || (exists &&
		(bindings[index].Priority != expected.Priority || !equalRulePins(bindings[index].PinnedRelease, expected.PinnedRelease)))) {
		return runtimeFault("VERSION_CONFLICT", "The rule set binding changed. Read it before editing.")
	}
	switch {
	case remove && !exists:
		return nil
	case remove:
		bindings = slices.Delete(bindings, index, index+1)
	default:
		version := set.LatestRelease
		if in.PinnedRelease != nil {
			version = *in.PinnedRelease
		}
		if _, err := loadRuntimeRuleRelease(ctx, tx.snapshot, set, version); err != nil {
			return err
		}
		if exists {
			if bindings[index].Priority == in.Priority && equalRulePins(bindings[index].PinnedRelease, in.PinnedRelease) {
				return nil
			}
			bindings[index] = in.BindingValue()
		} else {
			bindings = slices.Insert(bindings, index, in.BindingValue())
		}
	}
	if len(bindings) == 0 {
		tx.changes = append(tx.changes, Mutation{Key: runtimeRuleBindingsKey(in.Project), Delete: true})
	} else if err := tx.put(runtimeRuleBindingsKey(in.Project), bindings); err != nil {
		return err
	}
	return tx.recordProjectRulesChanged(&project, runtimeOwner, in.RuleSet)
}

func followsRuntimeRuleRelease(bindings []storage.RuleSetBinding, set runtimeRuleSet) bool {
	followsGlobal := set.Global
	first, _ := slices.BinarySearchFunc(bindings, storage.RuleSetBinding{RuleSet: set.Slug}, compareRuntimeRuleBindings)
	for _, row := range bindings[first:] {
		if row.RuleSet != set.Slug {
			break
		}
		if row.PinnedRelease == nil {
			return true
		}
		if row.RepositoryID == "" {
			followsGlobal = false
		}
	}
	return followsGlobal
}
