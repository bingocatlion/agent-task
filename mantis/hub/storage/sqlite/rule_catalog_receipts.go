// SPDX-License-Identifier: GPL-3.0-only
package sqlite

import (
	"context"
	"database/sql"
	"errors"

	"mantis.local/mantis/hub/storage"
)

type RuleCatalogReceipts struct{ Tx *sql.Tx }

func ruleReceiptTable(kind string) string {
	if kind == storage.LegacyRulePublishKind {
		return "legacy_rule_publish_receipts"
	}
	return "rule_catalog_receipts"
}

func (r RuleCatalogReceipts) Find(ctx context.Context, key storage.RuleCatalogReceiptKey) (storage.Receipt, bool, error) {
	var receipt storage.Receipt
	err := r.Tx.QueryRowContext(ctx, `SELECT fingerprint,body FROM `+ruleReceiptTable(key.Kind)+`
		WHERE slug=? AND principal_id=? AND kind=? AND request_id=?`, key.RuleSet, key.Principal, key.Kind, key.RequestID).
		Scan(&receipt.Fingerprint, &receipt.Body)
	if errors.Is(err, sql.ErrNoRows) {
		return receipt, false, nil
	}
	return receipt, err == nil, err
}

func (r RuleCatalogReceipts) Save(ctx context.Context, key storage.RuleCatalogReceiptKey, receipt storage.Receipt) error {
	_, err := r.Tx.ExecContext(ctx, `INSERT INTO `+ruleReceiptTable(key.Kind)+`(slug,principal_id,kind,request_id,fingerprint,body)
		VALUES(?,?,?,?,?,?)`, key.RuleSet, key.Principal, key.Kind, key.RequestID, receipt.Fingerprint, receipt.Body)
	return err
}
