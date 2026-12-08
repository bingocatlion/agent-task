// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

const legacyRuleLockNamespace int32 = 0x4d41524c

func (s *Schema) PublishRuntimeLegacyRule(ctx context.Context, tenant, token string, in storage.RuleInput) (storage.Rule, error) {
	return s.publishRuntimeLegacyRuleOn(ctx, s.pool, tenant, token, in)
}

func (s *Schema) publishRuntimeLegacyRuleOn(ctx context.Context, writer transactionStarter, tenant, token string, in storage.RuleInput) (storage.Rule, error) {
	return runKeyedRuleCatalogCommand(ctx, s, writer, tenant, in.RequestID, func(tx pgx.Tx, receipts storage.RuleCatalogReceiptWriter) (storage.Rule, error) {
		owner, err := requireRuntimeOwner(ctx, tx, tenant, token)
		if err != nil {
			return storage.Rule{}, err
		}
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1, hashtext($2 || chr(31) || $3))`,
			legacyRuleLockNamespace, tenant, in.Slug); err != nil {
			return storage.Rule{}, err
		}
		return in.RecordPublication(ctx, receipts, func(input storage.RuleInput) (storage.Rule, error) {
			result := storage.Rule{RuleInput: input, Author: owner.ID}
			err := tx.QueryRow(ctx, `INSERT INTO mantis.rules(tenant_id,slug,version,body,author,created_at)
				VALUES($1,$2,(SELECT COALESCE(MAX(version),0)+1 FROM mantis.rules WHERE tenant_id=$1 AND slug=$2),$3,$4,clock_timestamp())
				RETURNING version,created_at`, tenant, input.Slug, []byte(input.Body), owner.ID).Scan(&result.Version, &result.Created)
			result.Created = result.Created.UTC()
			return result, err
		})
	})
}

func (s *Schema) BindRuntimeLegacyRule(ctx context.Context, key storage.ProjectKey, token string, in storage.RuleBinding) (storage.RuleBinding, error) {
	return s.bindRuntimeLegacyRuleOn(ctx, s.pool, key, token, in)
}

func (s *Schema) bindRuntimeLegacyRuleOn(ctx context.Context, writer transactionStarter, key storage.ProjectKey, token string, in storage.RuleBinding) (storage.RuleBinding, error) {
	if in.RequestID != "" && key.Project != in.Project {
		return storage.RuleBinding{}, claimFault("VALIDATION", "Supply the project for this rule binding.")
	}
	return runProjectReceiptCommand(ctx, s.pool, writer, in.RequestID, func(tx pgx.Tx, replayOnly bool) (storage.RuleBinding, error) {
		_, expires, err := lockReviewAuthority(ctx, tx, key, token, true)
		if err != nil {
			return storage.RuleBinding{}, err
		}
		if _, err := projectReceiptCommandClock(ctx, tx, key, expires, replayOnly); err != nil {
			return storage.RuleBinding{}, err
		}
		return in.Record(ctx, commandReceipts{tx, key.Tenant}, func(in storage.RuleBinding) (storage.RuleBinding, error) {
			if replayOnly {
				return storage.RuleBinding{}, errUnknownTaskCommit
			}
			var found int
			err := tx.QueryRow(ctx, `SELECT version FROM mantis.rules WHERE tenant_id=$1 AND slug=$2
				AND ($3::BIGINT IS NULL OR version=$3) ORDER BY version DESC LIMIT 1`, key.Tenant, in.Slug, in.Version).Scan(&found)
			if errors.Is(err, pgx.ErrNoRows) {
				return storage.RuleBinding{}, claimFault("NOT_FOUND", "Rule or pinned version not found.")
			}
			if err != nil {
				return in, err
			}
			_, err = tx.Exec(ctx, `INSERT INTO mantis.rule_bindings(tenant_id,project_id,slug,version,position)
				VALUES($1,$2,$3,$4,$5) ON CONFLICT(tenant_id,project_id,slug)
				DO UPDATE SET version=EXCLUDED.version,position=EXCLUDED.position`, key.Tenant, key.Project, in.Slug, in.Version, in.Priority)
			return in, err
		})
	})
}

const runtimeLegacyRuleBindings = ` FROM mantis.rule_bindings b
	JOIN mantis.rules r ON r.tenant_id=b.tenant_id AND r.slug=b.slug AND r.version=COALESCE(b.version,
		(SELECT MAX(x.version) FROM mantis.rules x WHERE x.tenant_id=b.tenant_id AND x.slug=b.slug))
	WHERE b.tenant_id=$1 AND b.project_id=$2 ORDER BY b.position,r.slug COLLATE "C"`

func readRuntimeLegacyRules(ctx context.Context, tx pgx.Tx, key storage.ProjectKey) ([]storage.Rule, error) {
	rows, err := tx.Query(ctx, `SELECT r.slug,r.version,r.body,r.author,r.created_at`+runtimeLegacyRuleBindings, key.Tenant, key.Project)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, readRuntimeLegacyRuleRow)
}

func readRuntimeLegacyRuleRow(row pgx.CollectableRow) (storage.Rule, error) {
	var rule storage.Rule
	var body []byte
	err := row.Scan(&rule.Slug, &rule.Version, &body, &rule.Author, &rule.Created)
	rule.Body = string(body)
	rule.Created = rule.Created.UTC()
	return rule, err
}

const runtimeLegacyRuleReferencesSQL = `SELECT r.slug,r.version` + runtimeLegacyRuleBindings

func readRuntimeLegacyRuleReferences(ctx context.Context, tx pgx.Tx, key storage.ProjectKey) ([]storage.RuleVersionReference, error) {
	rows, err := tx.Query(ctx, runtimeLegacyRuleReferencesSQL, key.Tenant, key.Project)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[storage.RuleVersionReference])
}

func (s *Schema) ReadRuntimeRuleReferences(ctx context.Context, key storage.ProjectKey, token string) ([]storage.RuleVersionReference, error) {
	var out []storage.RuleVersionReference
	err := taskCommandWithIsolation(ctx, s.pool, pgx.RepeatableRead, func(tx pgx.Tx) error {
		if _, err := readProjectSnapshotCursor(ctx, tx, key, token); err != nil {
			return err
		}
		legacy, err := readRuntimeLegacyRuleReferences(ctx, tx, key)
		if err != nil {
			return err
		}
		selected, err := readRuntimeRuleSelections(ctx, tx, key.Tenant, storage.RuleSetScope{Project: key.Project}, "")
		if err != nil {
			return err
		}
		out = legacy
		for _, set := range selected {
			out = append(out, storage.RuleVersionReference{Slug: set.RuleSet, Version: set.Release})
		}
		return nil
	})
	return out, err
}
