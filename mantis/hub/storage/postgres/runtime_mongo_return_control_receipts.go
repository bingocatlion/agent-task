// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

// WithVerifiedMongoReturnControlReceipts reads credentials, provisioning, checklist and writeback receipts from the frozen source.
func (s *Schema) WithVerifiedMongoReturnControlReceipts(ctx context.Context, expected storage.CutoverReturn, owner, digest string,
	consume func(context.Context, storage.MongoReturnControlReceipts) error) error {
	return s.withMongoReturnSnapshot(ctx, expected, owner, digest, func(ctx context.Context, tx pgx.Tx, source storage.MongoReturnSource) error {
		predicate := `(` + returnCredentialRenewalReceiptPredicate + ` OR ` + returnCredentialRevocationReceiptPredicate + ` OR ` + returnCredentialRotationReceiptPredicate + ` OR ` +
			returnCredentialIssuanceReceiptPredicate + ` OR ` + returnAgentCreationReceiptPredicate + ` OR ` + returnProjectGrantReceiptPredicate + ` OR ` +
			returnAgentDeactivationReceiptPredicate + ` OR ` + returnIdentityPresenceReceiptPredicate + ` OR ` + returnChecklistImportReceiptPredicate + ` OR ` + returnProvisioningReceiptPredicate + ` OR ` +
			returnRuleProjectEditReceiptPredicate + ` OR ` + returnRunnerSettingsReceiptPredicate + ` OR ` + returnGraphBuildReceiptPredicate + ` OR ` + returnPlanControlReceiptPredicate + ` OR ` + returnRecoveryPreparationPredicate + ` OR kind LIKE 'writeback:%')`
		receipts, err := readMongoReturnReceipts(ctx, tx, source.PostgresReturn.Tenant, predicate)
		if err != nil {
			return err
		}
		return consume(ctx, storage.MongoReturnControlReceipts{Source: source, Receipts: receipts})
	})
}
