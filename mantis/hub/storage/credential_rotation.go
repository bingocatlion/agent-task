// SPDX-License-Identifier: GPL-3.0-only
package storage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strconv"
)

const CredentialRotationKind = "credential-rotation"

// RuntimeIssuedCredential includes the secret only for the authorized response.
type RuntimeIssuedCredential struct {
	RuntimeCredentialMetadata
	Token string `json:"token"`
}

type RuntimeCredentialRotation = RuntimeIssuedCredential

func CredentialRotationKey(ownerBearer string) [32]byte {
	if ownerBearer == "" {
		return [32]byte{}
	}
	return sha256.Sum256([]byte("mantis/credential-rotation-receipt/v1\x00" + ownerBearer))
}

// RecordRotation commits an encrypted receipt with issuance. Its caller holds the
// credential mutation lock and supplies the current primary ID only if it is active.
func (in RuntimeCredentialChange) RecordRotation(ctx context.Context, project string, receipts ReceiptWriter,
	ownerKey [32]byte, activeTokenID string, rotate func() (RuntimeCredentialRotation, error)) (RuntimeCredentialRotation, error) {
	if in.RequestID == "" {
		return rotate()
	}
	var zero RuntimeCredentialRotation
	if ownerKey == ([32]byte{}) {
		return zero, &TaskClaimError{Code: "FORBIDDEN", Message: "An authenticated Owner is required for a recoverable rotation."}
	}
	aead, err := NewClaimReceiptCipher(ownerKey)
	if err != nil {
		return zero, err
	}
	key := CommandKey{Project: project, Principal: "@owner", Kind: CredentialRotationKind, RequestID: in.RequestID}
	params := in.AgentID + "\x00" + strconv.FormatInt(int64(in.Lifetime), 10) + "\x00" + strconv.FormatInt(int64(in.Grace), 10)
	digest := sha256.Sum256([]byte(params))
	fingerprint := hex.EncodeToString(digest[:])
	coordinates := ClaimReceiptCoordinates("", key)
	prior, found, err := receipts.Find(ctx, key)
	if err != nil {
		return zero, err
	}
	if found {
		if prior.Fingerprint != fingerprint {
			return zero, &TaskClaimError{Code: "CONFLICT", Message: "Request ID was already used with different command parameters."}
		}
		body, err := aead.Open(nil, nil, prior.Body, coordinates)
		if err != nil {
			return zero, &TaskClaimError{Code: "CONFLICT", Message: "The rotation receipt is unavailable to this Owner credential."}
		}
		defer clear(body)
		var out RuntimeCredentialRotation
		if err := json.Unmarshal(body, &out); err != nil {
			return zero, err
		}
		if activeTokenID == "" || out.TokenID != activeTokenID || out.Actor.ID != in.AgentID || out.Actor.Project != project || out.Token == "" {
			return zero, &TaskClaimError{Code: "CONFLICT", Message: "The rotation receipt is no longer for the active primary credential."}
		}
		return out, nil
	}

	out, err := rotate()
	if err != nil {
		return zero, err
	}
	body, err := json.Marshal(out)
	if err != nil {
		return zero, err
	}
	defer clear(body)
	if err := receipts.Save(ctx, key, Receipt{Fingerprint: fingerprint, Body: aead.Seal(nil, nil, body, coordinates)}); err != nil {
		return zero, err
	}
	return out, nil
}
