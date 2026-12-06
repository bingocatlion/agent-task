// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

type ruleCatalogReceipts struct {
	tx     pgx.Tx
	tenant string
}

func ruleReceiptTable(kind string) string {
	if kind == storage.LegacyRulePublishKind {
		return "mantis.legacy_rule_publish_receipts"
	}
	return "mantis.rule_catalog_receipts"
}

func hasRuleCatalogReceipts(ctx context.Context, tx pgx.Tx, tenant string) (bool, error) {
	var present bool
	err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM mantis.rule_catalog_receipts WHERE tenant_id=$1)`, tenant).Scan(&present)
	return present, err
}

func (r ruleCatalogReceipts) Find(ctx context.Context, key storage.RuleCatalogReceiptKey) (storage.Receipt, bool, error) {
	var receipt storage.Receipt
	err := r.tx.QueryRow(ctx, `SELECT fingerprint,body FROM `+ruleReceiptTable(key.Kind)+`
		WHERE tenant_id=$1 AND slug=$2 AND principal_id=$3 AND kind=$4 AND request_id=$5`,
		r.tenant, key.RuleSet, key.Principal, key.Kind, key.RequestID).Scan(&receipt.Fingerprint, &receipt.Body)
	if errors.Is(err, pgx.ErrNoRows) {
		return receipt, false, nil
	}
	return receipt, err == nil, err
}

func (r ruleCatalogReceipts) Save(ctx context.Context, key storage.RuleCatalogReceiptKey, receipt storage.Receipt) error {
	_, err := r.tx.Exec(ctx, `INSERT INTO `+ruleReceiptTable(key.Kind)+`(tenant_id,slug,principal_id,kind,request_id,fingerprint,body)
		VALUES($1,$2,$3,$4,$5,$6,$7)`, r.tenant, key.RuleSet, key.Principal, key.Kind, key.RequestID,
		receipt.Fingerprint, receipt.Body)
	return err
}

// runKeyedRuleCatalogCommand reuses the catalog codec and original authority checks.
// Recovery stops at the first missing receipt before the write callback can run.
func runKeyedRuleCatalogCommand[T any](ctx context.Context, s *Schema, writer transactionStarter, tenant, request string,
	record func(pgx.Tx, storage.RuleCatalogReceiptWriter) (T, error),
) (T, error) {
	var result T
	err := taskCommand(ctx, writer, func(tx pgx.Tx) error {
		var err error
		result, err = record(tx, ruleCatalogReceipts{tx, tenant})
		return err
	})
	return recoverTaskCommandReceipt(ctx, s.pool, request, result, err, func(tx pgx.Tx) (T, error) {
		return record(tx, requiredRuleCatalogReceipt{ruleCatalogReceipts{tx, tenant}})
	})
}

type requiredRuleCatalogReceipt struct{ receipts ruleCatalogReceipts }

func (r requiredRuleCatalogReceipt) Find(ctx context.Context, key storage.RuleCatalogReceiptKey) (storage.Receipt, bool, error) {
	receipt, found, err := r.receipts.Find(ctx, key)
	if err == nil && !found {
		return receipt, false, errUnknownTaskCommit
	}
	return receipt, found, err
}

func (r requiredRuleCatalogReceipt) Save(context.Context, storage.RuleCatalogReceiptKey, storage.Receipt) error {
	return errUnknownTaskCommit
}
