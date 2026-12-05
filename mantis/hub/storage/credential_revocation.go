// SPDX-License-Identifier: GPL-3.0-only
package storage

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
)

const CredentialRevocationKind = "credential-revocation"

// RecordRevocation binds the acknowledgment to the original target in the caller's transaction.
func (in RuntimeCredentialChange) RecordRevocation(ctx context.Context, home string, receipts ReceiptWriter, revoke func() error) error {
	if in.RequestID == "" {
		return revoke()
	}
	if !ValidRuntimeIdentifier(in.RequestID) || !ValidRuntimeIdentifier(home) {
		return &TaskClaimError{Code: "VALIDATION", Message: "Recoverable revocation requires a valid request ID and primary project."}
	}
	params, err := json.Marshal(struct{ Agent, TokenID, Project string }{in.AgentID, in.TokenID, in.Project})
	if err != nil {
		return err
	}
	digest := sha256.Sum256(params)
	fingerprint := hex.EncodeToString(digest[:])
	key := CommandKey{Project: home, Principal: "@owner", Kind: CredentialRevocationKind, RequestID: in.RequestID}
	prior, found, err := receipts.Find(ctx, key)
	if err != nil {
		return err
	}
	if found {
		if prior.Fingerprint != fingerprint {
			return &TaskClaimError{Code: "CONFLICT", Message: "Request ID was already used with different command parameters."}
		}
		return ValidateCredentialRevocationReceipt(prior)
	}
	if err := revoke(); err != nil {
		return err
	}
	return receipts.Save(ctx, key, Receipt{Fingerprint: fingerprint, Body: []byte("{}")})
}

// ValidateCredentialRevocationReceipt checks the acknowledgment before replay or transfer.
func ValidateCredentialRevocationReceipt(receipt Receipt) error {
	if !ValidSHA256(receipt.Fingerprint) || receipt.CredentialFingerprint != "" || !bytes.Equal(receipt.Body, []byte("{}")) {
		return errors.New("invalid credential revocation receipt")
	}
	return nil
}
