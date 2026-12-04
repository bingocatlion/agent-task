// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"cmp"
	"context"
	"errors"
	"slices"

	"mantis.local/mantis/hub/storage"
)

const ruleSyncOverviewLimit = 200

func ruleSyncDirectoryKey(project, principal string) string {
	key := ruleSyncIndexFamily + "/" + project
	if principal != "" {
		key += "/" + principal
	}
	return key
}

func compareRuleSyncReceipts(a, b storage.RuleSyncReceipt) int {
	return cmp.Or(b.SyncedAt.Compare(a.SyncedAt), cmp.Compare(a.RepositoryID, b.RepositoryID), cmp.Compare(a.Principal, b.Principal),
		cmp.Compare(a.Machine, b.Machine), cmp.Compare(a.WorkspaceID, b.WorkspaceID), cmp.Compare(a.Target, b.Target), cmp.Compare(a.ClaudeMode, b.ClaudeMode))
}

func validateRuleSyncDirectory(project, principal string, rows []storage.RuleSyncReceipt) error {
	if len(rows) > ruleSyncOverviewLimit || !slices.IsSortedFunc(rows, compareRuleSyncReceipts) {
		return ErrNodeIntegrity
	}
	seen := make(map[string]bool, len(rows))
	for _, row := range rows {
		key := ruleSyncStateKey(row.Principal, row.RuleSyncScope)
		if !validRuleSyncReceipt(project, row) || (principal != "" && row.Principal != principal) || seen[key] {
			return ErrNodeIntegrity
		}
		seen[key] = true
	}
	return nil
}

func readRuleSyncDirectory(ctx context.Context, snap Snapshot, project, principal string) ([]storage.RuleSyncReceipt, error) {
	rows, found, err := record[[]storage.RuleSyncReceipt](ctx, snap, ruleSyncDirectoryKey(project, principal))
	if err != nil {
		return nil, err
	}
	if !found {
		return []storage.RuleSyncReceipt{}, nil
	}
	if len(rows) == 0 {
		return nil, ErrNodeIntegrity
	}
	return rows, validateRuleSyncDirectory(project, principal, rows)
}

// The bounded recent views are independent of each workspace's authoritative
// head. Advancing a receipt never discards an older workspace or replay key.
func (tx *runtimeMutation) updateRuleSyncDirectories(ctx context.Context, row storage.RuleSyncReceipt) error {
	principals := []string{""}
	if row.Principal != runtimeOwner {
		principals = append(principals, row.Principal)
	}
	key := ruleSyncStateKey(row.Principal, row.RuleSyncScope)
	for _, principal := range principals {
		rows, err := readRuleSyncDirectory(ctx, tx.snapshot, row.Project, principal)
		if err != nil {
			return err
		}
		rows = slices.DeleteFunc(rows, func(prior storage.RuleSyncReceipt) bool {
			return ruleSyncStateKey(prior.Principal, prior.RuleSyncScope) == key
		})
		rows = append(rows, row)
		slices.SortFunc(rows, compareRuleSyncReceipts)
		if err := tx.put(ruleSyncDirectoryKey(row.Project, principal), rows[:min(len(rows), ruleSyncOverviewLimit)]); err != nil {
			return err
		}
	}
	return nil
}

func visibleRuleSyncDirectory(ctx context.Context, snap Snapshot, project string, actor storage.RuntimeActor) ([]storage.RuleSyncReceipt, error) {
	if actor.Owner {
		return readRuleSyncDirectory(ctx, snap, project, "")
	}
	return readRuleSyncDirectory(ctx, snap, project, actor.ID)
}

func (s *TenantStore) ListRuntimeRuleSyncReceipts(ctx context.Context, key storage.ProjectKey, credential string) (_ []storage.RuleSyncReceipt, resultErr error) {
	if !validProject(key) {
		return nil, runtimeFault("VALIDATION", "Supply a valid project.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	snap, err := s.OpenSnapshot(ctx, key.Tenant)
	if err != nil {
		return nil, err
	}
	defer snap.finishSnapshotRead(ctx, &resultErr)
	actor, _, err := runtimeActor(ctx, snap, key.Project, credential)
	if err != nil {
		return nil, err
	}
	if _, err := projectRecord(ctx, snap, key.Project); err != nil {
		return nil, err
	}
	return visibleRuleSyncDirectory(ctx, snap, key.Project, actor)
}

func (s *TenantStore) ListRuntimeRuleSyncStatuses(ctx context.Context, key storage.ProjectKey, credential string,
	render storage.RuntimeRuleManifest) (_ []storage.RuleSyncOverview, resultErr error) {
	if !validProject(key) || render == nil {
		return nil, runtimeFault("VALIDATION", "Supply a valid workspace project.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	snap, err := s.OpenSnapshot(ctx, key.Tenant)
	if err != nil {
		return nil, err
	}
	defer snap.finishSnapshotRead(ctx, &resultErr)
	snap.verifiedNodes = make(map[string]treeNode)
	viewer, _, err := runtimeActor(ctx, snap, key.Project, credential)
	if err != nil {
		return nil, err
	}
	project, err := projectRecord(ctx, snap, key.Project)
	if err != nil {
		return nil, err
	}
	rows, err := visibleRuleSyncDirectory(ctx, snap, key.Project, viewer)
	if err != nil {
		return nil, err
	}
	return ruleSyncOverviews(ctx, snap, key, project, viewer, rows, render)
}

func ruleSyncOverviews(ctx context.Context, snap Snapshot, key storage.ProjectKey, project runtimeProject, viewer storage.RuntimeActor,
	rows []storage.RuleSyncReceipt, render storage.RuntimeRuleManifest) ([]storage.RuleSyncOverview, error) {
	actors := map[string]storage.RuntimeActor{viewer.ID: viewer}
	// A rules manifest varies by project, repository, target, mode and the
	// reporter's branch visibility. Machine and workspace identify its install.
	type manifestView struct{ principal, repo, target, mode string }
	digests := make(map[manifestView]string)
	out := make([]storage.RuleSyncOverview, 0, len(rows))
	for _, row := range rows {
		reporter, found := actors[row.Principal]
		if !found {
			var err error
			reporter, err = readRuleSyncReporter(ctx, snap, key.Project, row.Principal)
			if err != nil {
				return nil, err
			}
			actors[row.Principal] = reporter
		}
		coordinate := manifestView{row.Principal, row.RepositoryID, row.Target, row.ClaudeMode}
		digest, found := digests[coordinate]
		if !found && reporter.ID != "" {
			var err error
			digest, err = ruleSyncDigest(ctx, snap, key, project, reporter, row.RuleSyncScope, render)
			if err != nil {
				var fault *storage.TaskClaimError
				if !errors.As(err, &fault) || fault.Code != "NOT_FOUND" {
					return nil, err
				}
			}
			digests[coordinate] = digest
		}
		state := "unavailable"
		if digest != "" {
			state = "out_of_date"
			if digest == row.ManifestDigest {
				state = "current"
			}
		}
		out = append(out, storage.RuleSyncOverview{Receipt: row, State: state})
	}
	return out, nil
}

func readRuleSyncReporter(ctx context.Context, snap Snapshot, project, principal string) (storage.RuntimeActor, error) {
	var empty storage.RuntimeActor
	agent, found, err := record[runtimeAgent](ctx, snap, "agent/"+principal)
	if err != nil || !found || agent.Disabled {
		return empty, err
	}
	grant, found, err := record[runtimeGrant](ctx, snap, grantKey(project, principal))
	if err != nil || !found || !grant.Enabled {
		return empty, err
	}
	if grant.Project != project || !validScope(grant.Scope) || grant.CredentialEpoch < 1 || agent.Generation < 1 {
		return empty, ErrNodeIntegrity
	}
	at := snap.observedTime()
	for generation := agent.Generation; generation > 0; generation-- {
		_, token, err := credentialGeneration(ctx, snap, principal, generation)
		if err != nil {
			return empty, err
		}
		if token.Project != project || token.GrantEpoch != grant.CredentialEpoch || token.Policy != "" || !token.activeAt(at) {
			continue
		}
		if !storage.AllowsCredentialChannel(storage.WithCredentialRequestChannel(ctx, token.Channel), token.Channel) {
			return empty, ErrNodeIntegrity
		}
		return storage.RuntimeActor{ID: principal, Name: agent.Name, Project: project, Scope: grant.Scope, Reviewer: grant.Reviewer}, nil
	}
	return empty, nil
}
