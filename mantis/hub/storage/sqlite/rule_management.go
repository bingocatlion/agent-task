// SPDX-License-Identifier: GPL-3.0-only
package sqlite

import (
	"context"
	"database/sql"
	"errors"

	"mantis.local/mantis/hub/storage"
)

func ListEditableRuleSets(ctx context.Context, tx *sql.Tx, digest, channel, project string) ([]storage.RuleSetSelection, error) {
	rows, err := tx.QueryContext(ctx, `SELECT s.slug,s.name,s.is_global,
		COALESCE((SELECT MAX(r.release) FROM rule_set_releases r WHERE r.slug=s.slug),0)
		FROM credential_grants g JOIN rule_sets s ON s.slug=g.resource_id
		WHERE g.credential_hash=? AND g.project=? AND g.resource=? AND g.action=? AND g.channel=? AND g.enabled=1 ORDER BY s.slug`,
		digest, project, storage.RuleSetResource, storage.EditRuleDraft, channel)
	if err != nil {
		return nil, err
	}
	out := []storage.RuleSetSelection{}
	for rows.Next() {
		var selection storage.RuleSetSelection
		if err := rows.Scan(&selection.RuleSet, &selection.Name, &selection.Global, &selection.Release); err != nil {
			return nil, errors.Join(err, rows.Close())
		}
		out = append(out, selection)
	}
	return out, rows.Err()
}

func ListExactRuleBindings(ctx context.Context, tx *sql.Tx, scope storage.RuleSetScope) ([]storage.RuleSetBinding, error) {
	rows, err := tx.QueryContext(ctx, `SELECT slug,pinned_release,priority FROM project_rule_sets
		WHERE project=? AND repository_id=? ORDER BY priority,slug`, scope.Project, scope.RepositoryID)
	if err != nil {
		return nil, err
	}
	out := []storage.RuleSetBinding{}
	for rows.Next() {
		binding := storage.RuleSetBinding{Project: scope.Project, RepositoryID: scope.RepositoryID}
		if err := rows.Scan(&binding.RuleSet, &binding.PinnedRelease, &binding.Priority); err != nil {
			return nil, errors.Join(err, rows.Close())
		}
		out = append(out, binding)
	}
	return out, rows.Err()
}

func ListRuleOverrideKeys(ctx context.Context, tx *sql.Tx, scope storage.RuleSetScope) ([]storage.RuleOverrideKey, error) {
	rows, err := tx.QueryContext(ctx, `SELECT logical_path,target,version FROM project_rule_overrides
		WHERE project=? AND repository_id=? ORDER BY logical_path,target`, scope.Project, scope.RepositoryID)
	if err != nil {
		return nil, err
	}
	out := []storage.RuleOverrideKey{}
	for rows.Next() {
		key := storage.RuleOverrideKey{RepositoryID: scope.RepositoryID}
		if err := rows.Scan(&key.LogicalPath, &key.Target, &key.Version); err != nil {
			return nil, errors.Join(err, rows.Close())
		}
		out = append(out, key)
	}
	return out, rows.Err()
}
