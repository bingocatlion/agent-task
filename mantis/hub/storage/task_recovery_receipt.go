// SPDX-License-Identifier: GPL-3.0-only
package storage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strconv"
)

const (
	TaskRecoveryPreparationKind = "prepare-task-recovery"
	TaskRecoveryPreparedEvent   = "task_recovery_prepared"
)

// ValidateTaskRecoveryPreparationReceipt verifies the portable ciphertext envelope.
func ValidateTaskRecoveryPreparationReceipt(key CommandKey, receipt Receipt) error {
	if key.Kind != TaskRecoveryPreparationKind || !ValidRuntimeIdentifier(key.Project) ||
		!ValidRuntimeIdentifier(key.Principal) || !ValidRuntimeIdentifier(key.RequestID) ||
		!ValidSHA256(receipt.Fingerprint) || !ValidSHA256(receipt.CredentialFingerprint) ||
		len(receipt.Body) < 28 || len(receipt.Body) > 2048 {
		return errors.New("invalid recovery preparation receipt")
	}
	return nil
}

// TaskRecoveryPreparation links a recoverable ticket issuance to one lease generation.
type TaskRecoveryPreparation struct {
	TaskAccess
	LeaseGeneration int64
	RequestID       string
}

// Record commits the sealed ticket alongside its digest and audit event.
// The caller must authenticate the writer before invoking it and check that a
// replay still refers to the live, unconsumed ticket.
func (in TaskRecoveryPreparation) Record(ctx context.Context, receipts ReceiptWriter, agent, credentialDigest string, bearerKey [32]byte,
	active func(TaskRecoveryTicket) (bool, error), issue func() (TaskRecoveryTicket, error)) (TaskRecoveryTicket, error) {
	if in.RequestID == "" {
		return issue()
	}
	var empty TaskRecoveryTicket
	if !ValidRuntimeIdentifier(in.RequestID) {
		return empty, &TaskClaimError{Code: "VALIDATION", Message: "Supply a valid request ID."}
	}
	key := CommandKey{Project: in.Project, Principal: agent, Kind: TaskRecoveryPreparationKind, RequestID: in.RequestID}
	digest := sha256.Sum256([]byte(in.TaskID + "\x00" + strconv.FormatInt(in.LeaseGeneration, 10)))
	fingerprint := hex.EncodeToString(digest[:])
	prior, found, err := receipts.Find(ctx, key)
	if err != nil {
		return empty, err
	}
	if found && prior.Fingerprint != fingerprint {
		return empty, &TaskClaimError{Code: "CONFLICT", Message: "Request ID was already used with different command parameters."}
	}
	if found && prior.CredentialFingerprint != credentialDigest {
		return empty, &TaskClaimError{Code: "LEASE_LOST", Message: "The credential used to prepare recovery is no longer current."}
	}
	aead, err := NewClaimReceiptCipher(bearerKey)
	if err != nil {
		return empty, err
	}
	// The credential and project coordinates stay the same across storage cutovers.
	associated := ClaimReceiptCoordinates("", key)
	if found {
		body, err := aead.Open(nil, nil, prior.Body, associated)
		if err != nil {
			return empty, err
		}
		defer clear(body)
		var out TaskRecoveryTicket
		if err := json.Unmarshal(body, &out); err != nil {
			return empty, err
		}
		ok, err := active(out)
		if err != nil {
			return empty, err
		}
		if !ok {
			return empty, &TaskClaimError{Code: "LEASE_LOST", Message: "The recovery credential is used, expired, or no longer current."}
		}
		return out, nil
	}
	out, err := issue()
	if err != nil {
		return empty, err
	}
	body, err := json.Marshal(out)
	if err != nil {
		return empty, err
	}
	defer clear(body)
	err = receipts.Save(ctx, key, Receipt{Fingerprint: fingerprint, CredentialFingerprint: credentialDigest,
		Body: aead.Seal(nil, nil, body, associated)})
	if err != nil {
		return empty, err
	}
	return out, nil
}
