// SPDX-License-Identifier: GPL-3.0-only
package storage

import "errors"

func IsProvisioningReceiptKind(kind string) bool {
	return kind == ProjectCreationKind || kind == EnrollmentIssuanceKind
}

// ValidateProvisioningReceipt validates a portable receipt without decrypting an invitation.
func ValidateProvisioningReceipt(key CommandKey, receipt Receipt) error {
	if key.Kind == ProjectCreationKind {
		_, err := DecodeProjectCreationReceipt(key, receipt)
		return err
	}
	if key.Kind != EnrollmentIssuanceKind || key.Principal != "@owner" || !ValidRuntimeIdentifier(key.Project) ||
		!ValidRuntimeIdentifier(key.RequestID) || !ValidSHA256(receipt.Fingerprint) || receipt.CredentialFingerprint != "" || len(receipt.Body) < 32 {
		return errors.New("invalid enrollment issuance receipt")
	}
	return nil
}
