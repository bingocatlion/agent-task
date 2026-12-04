// SPDX-License-Identifier: GPL-3.0-only
package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"

	"mantis.local/mantis/hub/storage"
)

func ReadProjectRuleOverride(ctx context.Context, tx *sql.Tx, in storage.RuleOverrideQuery) (storage.RuleOverride, error) {
	var out storage.RuleOverride
	var delivery string
	var template bool
	out.Project, out.RepositoryID, out.LogicalPath, out.Target = in.Project, in.RepositoryID, in.LogicalPath, in.Target
	err := tx.QueryRowContext(ctx, `SELECT merge_mode,body,version,template_enabled,delivery FROM project_rule_overrides
		WHERE project=? AND repository_id=? AND logical_path=? AND target=?`, in.Project, in.RepositoryID, in.LogicalPath, in.Target).
		Scan(&out.MergeMode, &out.Body, &out.Version, &template, &delivery)
	if err != nil {
		return storage.RuleOverride{}, err
	}
	out.Template, out.ExpectedVersion = &template, &out.Version
	err = json.Unmarshal([]byte(delivery), &out.RuleDelivery)
	return out, err
}

func SaveProjectRuleOverride(ctx context.Context, tx *sql.Tx, in storage.RuleOverrideInput, actor string, now int64, template bool, delivery string) (int, error) {
	var version int
	var err error
	if *in.ExpectedVersion == 0 {
		err = tx.QueryRowContext(ctx, `INSERT INTO project_rule_overrides
			(project,repository_id,logical_path,target,version,merge_mode,body,author,updated,template_enabled,delivery) VALUES(?,?,?,?,1,?,?,?,?,?,?)
			ON CONFLICT(project,repository_id,logical_path,target) DO NOTHING RETURNING version`,
			in.Project, in.RepositoryID, in.LogicalPath, in.Target, in.MergeMode, in.Body, actor, now, template, delivery).Scan(&version)
	} else {
		err = tx.QueryRowContext(ctx, `UPDATE project_rule_overrides SET version=version+1,merge_mode=?,body=?,author=?,updated=?,template_enabled=?,delivery=?
			WHERE project=? AND repository_id=? AND logical_path=? AND target=? AND version=? RETURNING version`,
			in.MergeMode, in.Body, actor, now, template, delivery, in.Project, in.RepositoryID, in.LogicalPath, in.Target,
			*in.ExpectedVersion).Scan(&version)
	}
	return version, err
}

func ReadProjectRuleVariables(ctx context.Context, tx *sql.Tx, project string) (storage.ProjectRuleVariables, error) {
	out := storage.ProjectRuleVariables{Project: project}
	var raw string
	err := tx.QueryRowContext(ctx, `SELECT COALESCE(NULLIF(rule_name,''),id),rule_vars,rule_vars_revision
		FROM projects WHERE id=?`, project).Scan(&out.Name, &raw, &out.Revision)
	if err != nil {
		return storage.ProjectRuleVariables{}, err
	}
	err = json.Unmarshal([]byte(raw), &out.Variables)
	return out, err
}

func UpdateProjectRuleVariables(ctx context.Context, tx *sql.Tx, project, name, raw string) error {
	_, err := tx.ExecContext(ctx, "UPDATE projects SET rule_name=?,rule_vars=?,rule_vars_revision=rule_vars_revision+1 WHERE id=?",
		name, raw, project)
	return err
}

func ReadRuleTemplateDefaultBranch(ctx context.Context, tx *sql.Tx, repository string) (string, error) {
	var branch string
	err := tx.QueryRowContext(ctx, "SELECT default_branch FROM repository_branch_inventories WHERE repository_id=?", repository).Scan(&branch)
	return branch, err
}
