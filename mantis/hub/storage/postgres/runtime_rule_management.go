// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

func (s *Schema) ReadRuntimeRuleManagement(ctx context.Context, key storage.ProjectKey, token, repo string) (storage.RuleManagement, error) {
	var out storage.RuleManagement
	err := taskCommandWithIsolation(ctx, s.pool, pgx.RepeatableRead, func(tx pgx.Tx) error {
		scope := storage.RuleSetScope{Project: key.Project, RepositoryID: repo}
		actor, err := authorizeRuntimeRuleScope(ctx, tx, key.Tenant, token, scope)
		if err != nil {
			return err
		}
		out = storage.RuleManagement{Bindings: []storage.RuleSetBinding{}, Overrides: []storage.RuleOverrideKey{}}
		selected, err := readRuntimeRuleSelections(ctx, tx, key.Tenant, scope, "")
		if err != nil {
			return err
		}
		out.PublishedRuleSets = ruleSelections(selected)
		if actor.Owner {
			err = populateRuntimeRuleManager(ctx, tx, key, repo, &out)
		} else {
			err = populateRuntimeRuleEditor(ctx, tx, key, token, &out)
		}
		if err != nil || !out.CanEditOverrides {
			return err
		}
		out.Overrides, err = listRuntimeRuleOverrideKeys(ctx, tx, key, repo)
		return err
	})
	return out, err
}

func ruleSelections(selected []runtimeRuleSelection) []storage.RuleSetSelection {
	out := make([]storage.RuleSetSelection, 0, len(selected))
	for _, item := range selected {
		out = append(out, item.RuleSetSelection)
	}
	return out
}

func populateRuntimeRuleManager(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, repo string, out *storage.RuleManagement) error {
	selected, err := readRuntimeRuleSelections(ctx, tx, key.Tenant, storage.RuleSetScope{}, "")
	if err != nil {
		return err
	}
	out.EditableRuleSets, out.CanEditOverrides = ruleSelections(selected), true
	variables, err := readRuntimeRuleVariables(ctx, tx, key)
	if err != nil {
		return err
	}
	out.Variables = &variables
	out.Bindings, err = listRuntimeRuleBindings(ctx, tx, key, repo)
	return err
}

func populateRuntimeRuleEditor(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, token string, out *storage.RuleManagement) error {
	const grants = ` FROM mantis.rule_grants g JOIN mantis.agent_tokens t USING (tenant_id,token_id)`
	const scope = ` g.tenant_id=$1 AND g.project_id=$2 AND t.token_hash=$3 AND g.channel=$4 AND g.enabled`
	args := []any{key.Tenant, key.Project, credentialDigest(token), storage.CredentialRequestChannel(ctx)}
	var err error
	err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1`+grants+` WHERE`+scope+` AND g.resource='project_rules'
		AND g.resource_id=$2 AND g.action='edit_override')`, args...).Scan(&out.CanEditOverrides)
	if err != nil {
		return err
	}
	rows, err := tx.Query(ctx, `SELECT s.slug,s.name,s.is_global,
		COALESCE((SELECT MAX(r.release) FROM mantis.rule_set_releases r WHERE r.tenant_id=s.tenant_id AND r.slug=s.slug),0)`+
		grants+` JOIN mantis.rule_sets s ON s.tenant_id=g.tenant_id AND s.slug=g.rule_set_slug
		WHERE`+scope+` AND g.resource='rule_set' AND g.action='edit_draft' ORDER BY s.slug COLLATE "C"`, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	out.EditableRuleSets = []storage.RuleSetSelection{}
	for rows.Next() {
		var item storage.RuleSetSelection
		if err := rows.Scan(&item.RuleSet, &item.Name, &item.Global, &item.Release); err != nil {
			return err
		}
		out.EditableRuleSets = append(out.EditableRuleSets, item)
	}
	return rows.Err()
}

func listRuntimeRuleBindings(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, repo string) ([]storage.RuleSetBinding, error) {
	rows, err := tx.Query(ctx, `SELECT slug,pinned_release,priority FROM mantis.project_rule_sets
		WHERE tenant_id=$1 AND project_id=$2 AND repository_id=$3 ORDER BY priority,slug COLLATE "C"`,
		key.Tenant, key.Project, repo)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []storage.RuleSetBinding{}
	for rows.Next() {
		item := storage.RuleSetBinding{Project: key.Project, RepositoryID: repo}
		if err := rows.Scan(&item.RuleSet, &item.PinnedRelease, &item.Priority); err != nil {
			return nil, err
		}
		out = append(out, item)
	}
	return out, rows.Err()
}

func listRuntimeRuleOverrideKeys(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, repo string) ([]storage.RuleOverrideKey, error) {
	rows, err := tx.Query(ctx, `SELECT logical_path,target,version FROM mantis.project_rule_overrides
		WHERE tenant_id=$1 AND project_id=$2 AND repository_id=$3 ORDER BY logical_path COLLATE "C",target`,
		key.Tenant, key.Project, repo)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []storage.RuleOverrideKey{}
	for rows.Next() {
		item := storage.RuleOverrideKey{RepositoryID: repo}
		if err := rows.Scan(&item.LogicalPath, &item.Target, &item.Version); err != nil {
			return nil, err
		}
		out = append(out, item)
	}
	return out, rows.Err()
}
