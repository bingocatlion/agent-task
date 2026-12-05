// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

// WithVerifiedMongoReturnLegacyRules reads complete revisions and bindings from the frozen source.
func (s *Schema) WithVerifiedMongoReturnLegacyRules(ctx context.Context, expected storage.CutoverReturn, owner, digest string,
	consume func(context.Context, storage.MongoReturnLegacyRules) error) error {
	return s.withMongoReturnSnapshot(ctx, expected, owner, digest, func(ctx context.Context, tx pgx.Tx, source storage.MongoReturnSource) error {
		tenant := source.PostgresReturn.Tenant
		rules, err := collectMongoReturnRows(ctx, tx, tenant, `SELECT slug,version,body,author,created_at
			FROM mantis.rules WHERE tenant_id=$1 ORDER BY slug COLLATE "C",version`, readRuntimeLegacyRuleRow)
		if err != nil {
			return err
		}
		bindings, err := collectMongoReturnRows(ctx, tx, tenant, `SELECT project_id,slug,version,position
			FROM mantis.rule_bindings WHERE tenant_id=$1 ORDER BY project_id COLLATE "C",slug COLLATE "C"`,
			pgx.RowToStructByPos[storage.RuleBinding])
		if err != nil {
			return err
		}
		var receipts []storage.RuntimeArchiveRuleCatalogReceipt
		if source.Rows["legacy_rule_publish_receipts"] != 0 {
			receipts, err = collectMongoReturnRows(ctx, tx, tenant, returnLegacyRuleReceipts.query, scanRuntimeRuleReceipt)
			if err != nil {
				return err
			}
			if err := storage.ValidateLegacyRuleReceipts(rules, receipts); err != nil {
				return err
			}
		}
		return consume(ctx, storage.MongoReturnLegacyRules{Source: source, Rules: rules, Bindings: bindings, Receipts: receipts})
	})
}
