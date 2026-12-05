// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"

	"mantis.local/mantis/hub/storage"
)

type ruleCatalogReceipts struct{ credentialReceipts }

// The BSON receipt collection scopes rule catalog kinds by slug. It has no
// project foreign key and the kind keeps catalog and project coordinates disjoint.
func (r ruleCatalogReceipts) Find(ctx context.Context, key storage.RuleCatalogReceiptKey) (storage.Receipt, bool, error) {
	return r.credentialReceipts.Find(ctx, catalogReceiptCoordinate(key))
}

func (r ruleCatalogReceipts) Save(ctx context.Context, key storage.RuleCatalogReceiptKey, receipt storage.Receipt) error {
	return r.credentialReceipts.Save(ctx, catalogReceiptCoordinate(key), receipt)
}

func catalogReceiptCoordinate(key storage.RuleCatalogReceiptKey) storage.CommandKey {
	return storage.CommandKey{Project: key.RuleSet, Principal: key.Principal, Kind: key.Kind, RequestID: key.RequestID}
}
