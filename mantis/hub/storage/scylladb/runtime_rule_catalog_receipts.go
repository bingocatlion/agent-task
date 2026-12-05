// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"

	"mantis.local/mantis/hub/storage"
)

type ruleCatalogReceipts struct{ tx *runtimeMutation }

func ruleCatalogReceiptCoordinate(key storage.RuleCatalogReceiptKey) string {
	return key.Kind + "/" + key.RuleSet + "/" + key.Principal + "/" + key.RequestID
}

func (r ruleCatalogReceipts) Find(ctx context.Context, key storage.RuleCatalogReceiptKey) (storage.Receipt, bool, error) {
	return record[storage.Receipt](ctx, r.tx.snapshot, ruleCatalogReceiptCoordinate(key))
}

func (r ruleCatalogReceipts) Save(_ context.Context, key storage.RuleCatalogReceiptKey, receipt storage.Receipt) error {
	return r.tx.put(ruleCatalogReceiptCoordinate(key), receipt)
}
