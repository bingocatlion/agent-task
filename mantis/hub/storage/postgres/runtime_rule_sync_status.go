// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

func (s *Schema) ListRuntimeRuleSyncStatuses(ctx context.Context, key storage.ProjectKey, token string, render storage.RuntimeRuleManifest) ([]storage.RuleSyncOverview, error) {
	var out []storage.RuleSyncOverview
	err := taskCommandWithIsolation(ctx, s.pool, pgx.RepeatableRead, func(tx pgx.Tx) error {
		actor, _, err := runtimeProjectReader(ctx, tx, key, token)
		if err != nil {
			return err
		}
		rows, err := readRuntimeRuleSyncReceipts(ctx, tx, key, actor)
		if err != nil {
			return err
		}
		out, err = runtimeRuleSyncOverviews(ctx, tx, key, actor, rows, render)
		return err
	})
	return out, err
}

type runtimeRuleSyncRollupKey struct{ principal, repo, target, mode string }

func runtimeRuleSyncOverviews(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, viewer storage.RuntimeActor,
	rows []storage.RuleSyncReceipt, render storage.RuntimeRuleManifest) ([]storage.RuleSyncOverview, error) {
	actors := map[string]storage.RuntimeActor{viewer.ID: viewer}
	digests := make(map[runtimeRuleSyncRollupKey]string)
	out := make([]storage.RuleSyncOverview, 0, len(rows))
	for _, receipt := range rows {
		reporter, found := actors[receipt.Principal]
		if !found {
			var err error
			reporter, err = readRuntimeRuleSyncReporter(ctx, tx, key, receipt.Principal)
			if err != nil {
				return nil, err
			}
			actors[receipt.Principal] = reporter
		}
		coord := runtimeRuleSyncRollupKey{receipt.Principal, receipt.RepositoryID, receipt.Target, receipt.ClaudeMode}
		digest, found := digests[coord]
		if !found && reporter.ID != "" {
			var err error
			digest, err = runtimeRuleManifest(ctx, tx, key, reporter, receipt.RuleSyncScope, render)
			if err != nil {
				var problem *storage.TaskClaimError
				if !errors.As(err, &problem) || problem.Code != "NOT_FOUND" {
					return nil, err
				}
			}
			digests[coord] = digest
		}
		state := "unavailable"
		if digest != "" {
			state = "out_of_date"
			if digest == receipt.ManifestDigest {
				state = "current"
			}
		}
		out = append(out, storage.RuleSyncOverview{Receipt: receipt, State: state})
	}
	return out, nil
}

// An Owner's overview evaluates each receipt from the reporting principal's
// current view, including ref grants and whether any usable credential remains.
func readRuntimeRuleSyncReporter(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, id string) (storage.RuntimeActor, error) {
	actor := storage.RuntimeActor{Project: key.Project}
	err := tx.QueryRow(ctx, `SELECT a.id,g.scope,g.reviewer FROM mantis.agents a
		JOIN mantis.project_grants g ON g.tenant_id=a.tenant_id AND g.agent_id=a.id
		WHERE a.tenant_id=$1 AND a.id=$2 AND a.disabled_at IS NULL AND g.project_id=$3 AND g.enabled AND NOT g.is_owner
		AND EXISTS(SELECT 1 FROM mantis.agent_tokens c`+managedConsoleCredentialReadJoins+`
			WHERE c.tenant_id=a.tenant_id AND c.agent_id=a.id AND c.revoked_at IS NULL AND c.permission_policy=''
			AND COALESCE(c.project_id,a.home_project)=$3 AND `+managedConsoleSubjectDeadlineSQL+`>clock_timestamp())`,
		key.Tenant, id, key.Project).Scan(&actor.ID, &actor.Scope, &actor.Reviewer)
	if errors.Is(err, pgx.ErrNoRows) {
		return storage.RuntimeActor{}, nil
	}
	return actor, err
}
