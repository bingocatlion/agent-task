// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import "mantis.local/mantis/hub/storage"

func ruleCatalogReceiptCoordinate(key storage.RuleCatalogReceiptKey) string {
	return key.Kind + "/" + key.RuleSet + "/" + key.Principal + "/" + key.RequestID
}
