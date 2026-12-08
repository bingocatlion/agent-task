// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

const runtimeRuleVariablesSQL = `SELECT rule_display_name,rule_variables,rule_variables_revision FROM mantis.projects
	WHERE tenant_id=$1 AND id=$2`

func readRuntimeRuleVariables(ctx context.Context, tx pgx.Tx, key storage.ProjectKey) (storage.ProjectRuleVariables, error) {
	return scanRuntimeRuleVariables(tx.QueryRow(ctx, runtimeRuleVariablesSQL, key.Tenant, key.Project), key)
}

func scanRuntimeRuleVariables(row pgx.Row, key storage.ProjectKey) (storage.ProjectRuleVariables, error) {
	out := storage.ProjectRuleVariables{Project: key.Project}
	var name []byte
	var raw string
	err := row.Scan(&name, &raw, &out.Revision)
	if errors.Is(err, pgx.ErrNoRows) {
		err = claimFault("NOT_FOUND", "Project not found.")
	}
	if err != nil {
		return out, err
	}
	out.Name = string(name)
	if out.Name == "" {
		out.Name = key.Project
	}
	return out, json.Unmarshal([]byte(raw), &out.Variables)
}

func (s *Schema) ReadRuntimeRuleVariables(ctx context.Context, key storage.ProjectKey, token string) (storage.ProjectRuleVariables, error) {
	var out storage.ProjectRuleVariables
	err := taskCommand(ctx, s.pool, func(tx pgx.Tx) error {
		if _, err := requireRuntimeOwner(ctx, tx, key.Tenant, token); err != nil {
			return err
		}
		var err error
		out, err = readRuntimeRuleVariables(ctx, tx, key)
		return err
	})
	return out, err
}

func (s *Schema) WriteRuntimeRuleVariables(ctx context.Context, key storage.ProjectKey, token string, in storage.ProjectRuleVariablesInput, raw string) (storage.ProjectRuleVariables, error) {
	return s.writeRuntimeRuleVariablesOn(ctx, s.pool, key, token, in, raw)
}

func (s *Schema) writeRuntimeRuleVariablesOn(ctx context.Context, writer transactionStarter, key storage.ProjectKey, token string, in storage.ProjectRuleVariablesInput, raw string) (storage.ProjectRuleVariables, error) {
	if in.ExpectedRevision == nil || in.Project != key.Project {
		return storage.ProjectRuleVariables{}, claimFault("VALIDATION", "Supply the project and an expected revision for its rule variables.")
	}
	return runKeyedReceiptCommand(ctx, s, writer, key.Tenant, in.RequestID, func(tx pgx.Tx, receipts storage.ReceiptWriter) (storage.ProjectRuleVariables, error) {
		actor, err := requireRuntimeOwner(ctx, tx, key.Tenant, token)
		if err != nil {
			return storage.ProjectRuleVariables{}, err
		}
		_, now, err := lockTaskProject(ctx, tx, key)
		if err != nil {
			return storage.ProjectRuleVariables{}, err
		}
		return in.Record(ctx, receipts, raw, func() (storage.ProjectRuleVariables, error) {
			var empty storage.ProjectRuleVariables
			updated, err := tx.Exec(ctx, `UPDATE mantis.projects SET rule_display_name=$3,rule_variables=$4,rule_variables_revision=rule_variables_revision+1
				WHERE tenant_id=$1 AND id=$2 AND rule_variables_revision=$5`, key.Tenant, key.Project, []byte(in.Name), raw, *in.ExpectedRevision)
			if err != nil {
				return empty, err
			}
			if updated.RowsAffected() != 1 {
				return empty, claimFault("VERSION_CONFLICT", "Project rule variables changed. Read their current revision.")
			}
			result, err := readRuntimeRuleVariables(ctx, tx, key)
			if err != nil {
				return empty, err
			}
			_, err = appendTaskEvent(ctx, tx, key, "", actor.ID, "project.rules_changed", "variables", now)
			return result, err
		})
	})
}

func (s *Schema) ReadRuntimeRuleOverride(ctx context.Context, key storage.ProjectKey, token string, in storage.RuleOverrideQuery) (storage.RuleOverride, error) {
	var out storage.RuleOverride
	err := taskCommand(ctx, s.pool, func(tx pgx.Tx) error {
		if _, err := authorizeRuntimeRuleGrant(ctx, tx, key, token, storage.ProjectRuleResource, key.Project, storage.EditRuleOverride); err != nil {
			return err
		}
		if err := requireRuntimeRuleRepository(ctx, tx, key, in.RepositoryID); err != nil {
			return err
		}
		var raw string
		err := tx.QueryRow(ctx, `SELECT payload FROM mantis.project_rule_overrides
			WHERE tenant_id=$1 AND project_id=$2 AND repository_id=$3 AND logical_path=$4 AND target=$5`,
			key.Tenant, key.Project, in.RepositoryID, in.LogicalPath, in.Target).Scan(&raw)
		if errors.Is(err, pgx.ErrNoRows) {
			return claimFault("NOT_FOUND", "Project rule override not found.")
		}
		if err != nil {
			return err
		}
		if err := json.Unmarshal([]byte(raw), &out); err != nil {
			return err
		}
		out.ExpectedVersion = &out.Version
		return nil
	})
	return out, err
}

func (s *Schema) WriteRuntimeRuleOverride(ctx context.Context, key storage.ProjectKey, token string, in storage.RuleOverrideInput, template bool) (storage.RuleOverride, error) {
	return s.writeRuntimeRuleOverrideOn(ctx, s.pool, key, token, in, template)
}

func (s *Schema) writeRuntimeRuleOverrideOn(ctx context.Context, writer transactionStarter, key storage.ProjectKey, token string, in storage.RuleOverrideInput, template bool) (storage.RuleOverride, error) {
	if in.ExpectedVersion == nil || (in.RequestID != "" && in.Project != key.Project) {
		return storage.RuleOverride{}, claimFault("VALIDATION", "Supply the project and an expected override version.")
	}
	in.Project = key.Project
	return runKeyedReceiptCommand(ctx, s, writer, key.Tenant, in.RequestID, func(tx pgx.Tx, receipts storage.ReceiptWriter) (storage.RuleOverride, error) {
		actor, err := authorizeRuntimeRuleGrant(ctx, tx, key, token, storage.ProjectRuleResource, key.Project, storage.EditRuleOverride)
		if err != nil {
			return storage.RuleOverride{}, err
		}
		_, now, err := lockTaskProject(ctx, tx, key)
		if err != nil {
			return storage.RuleOverride{}, err
		}
		if err := requireRuntimeRuleRepository(ctx, tx, key, in.RepositoryID); err != nil {
			return storage.RuleOverride{}, err
		}
		return in.Record(ctx, receipts, actor, credentialDigest(token), template,
			func(in storage.RuleOverrideInput) (storage.RuleOverride, error) {
				result := storage.RuleOverride{RuleOverrideInput: in, Version: *in.ExpectedVersion + 1}
				body := result
				body.ExpectedVersion, body.Template = nil, &template
				payload, err := json.Marshal(body)
				if err != nil {
					return storage.RuleOverride{}, err
				}
				args := []any{key.Tenant, key.Project, in.RepositoryID, in.LogicalPath, in.Target, result.Version, actor.ID, now, string(payload)}
				query := `INSERT INTO mantis.project_rule_overrides(tenant_id,project_id,repository_id,logical_path,target,version,author,modified_at,payload)
					VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9) ON CONFLICT DO NOTHING`
				if *in.ExpectedVersion > 0 {
					query = `UPDATE mantis.project_rule_overrides SET version=$6,author=$7,modified_at=$8,payload=$9
						WHERE tenant_id=$1 AND project_id=$2 AND repository_id=$3 AND logical_path=$4 AND target=$5 AND version=$6-1`
				}
				changed, err := tx.Exec(ctx, query, args...)
				if err != nil {
					return storage.RuleOverride{}, err
				}
				if changed.RowsAffected() != 1 {
					return storage.RuleOverride{}, claimFault("VERSION_CONFLICT", "The rule override changed. Read its current version before editing.")
				}
				_, err = appendTaskEvent(ctx, tx, key, "", actor.ID, "project.rules_changed", in.LogicalPath, now)
				return result, err
			})
	})
}

const runtimeRuleOverridesSQL = `SELECT payload FROM mantis.project_rule_overrides
	WHERE tenant_id=$1 AND project_id=$2 AND repository_id IN ('',$3) AND target IN ('all',$4)
	ORDER BY (repository_id<>''),logical_path COLLATE "C",(target<>'all')`

func collectRuntimeRuleOverrides(rows pgx.Rows) ([]storage.RuntimeRuleBlock, error) {
	defer rows.Close()
	var out []storage.RuntimeRuleBlock
	for rows.Next() {
		var raw string
		var override storage.RuleOverride
		if err := rows.Scan(&raw); err != nil {
			return nil, err
		}
		if err := json.Unmarshal([]byte(raw), &override); err != nil {
			return nil, err
		}
		file := storage.RuleFileVersion{RuleDelivery: override.RuleDelivery, LogicalPath: override.LogicalPath, Target: override.Target,
			MergeMode: override.MergeMode, Version: override.Version, Body: override.Body, Template: override.Template != nil && *override.Template}
		out = append(out, storage.RuntimeRuleBlock{File: file, Layer: 3, Defaults: "{}", Selection: storage.RuleSetSelection{RepositoryID: override.RepositoryID}})
	}
	return out, rows.Err()
}
