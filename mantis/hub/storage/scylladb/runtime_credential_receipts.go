// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"

	"mantis.local/mantis/hub/storage"
)

type credentialReceipts struct{ tx *runtimeMutation }

// credentialReceiptKey preserves the legacy key layout for Owner-only commands.
func credentialReceiptKey(key storage.CommandKey) string {
	prefix := key.Kind + "/" + key.Project + "/"
	switch key.Kind {
	case storage.RuleOverrideWriteKind, storage.DirectEnrollmentKind, storage.RegistrationSubmissionKind, storage.RegistrationClaimKind:
		prefix += key.Principal + "/"
	}
	return prefix + key.RequestID
}

// Find reads the receipt visible at the transaction's original tenant root.
func (r credentialReceipts) Find(ctx context.Context, key storage.CommandKey) (storage.Receipt, bool, error) {
	return record[storage.Receipt](ctx, r.tx.snapshot, credentialReceiptKey(key))
}

// Save adds the encrypted receipt to the same tenant-root publication as the token.
func (r credentialReceipts) Save(_ context.Context, key storage.CommandKey, receipt storage.Receipt) error {
	return r.tx.put(credentialReceiptKey(key), receipt)
}
