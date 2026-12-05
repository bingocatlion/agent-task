// SPDX-License-Identifier: GPL-3.0-only
package storage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strconv"
	"time"
)

const EnrollmentIssuanceKind = "enrollment-issuance"

type RuntimeEnrollmentIssuance struct {
	RuntimeEnrollmentDraft
	RequestID string
}

type RuntimeIssuedEnrollment struct {
	Code    string    `json:"code"`
	Expires time.Time `json:"expires_at"`
}

// Record saves the encrypted invitation in the same commit as its digest and audit event.
func (in RuntimeEnrollmentIssuance) Record(ctx context.Context, receipts ReceiptWriter, ownerKey [32]byte,
	active func(RuntimeIssuedEnrollment) (bool, error), issue func() (RuntimeIssuedEnrollment, error)) (RuntimeIssuedEnrollment, error) {
	if in.RequestID == "" {
		return issue()
	}
	var empty RuntimeIssuedEnrollment
	if !ValidRuntimeIdentifier(in.Project) || !ValidRuntimeIdentifier(in.RequestID) {
		return empty, &TaskClaimError{Code: "VALIDATION", Message: "Supply a valid project and request ID."}
	}
	if ownerKey == ([32]byte{}) {
		return empty, &TaskClaimError{Code: "FORBIDDEN", Message: "An authenticated Owner is required for recoverable enrollment issuance."}
	}
	key := CommandKey{Project: in.Project, Principal: "@owner", Kind: EnrollmentIssuanceKind, RequestID: in.RequestID}
	fingerprint := sha256.Sum256([]byte(in.Scope + "\x00" + strconv.FormatBool(in.Approval)))
	digest := hex.EncodeToString(fingerprint[:])
	coordinates := ClaimReceiptCoordinates("", key)
	aead, err := NewClaimReceiptCipher(ownerKey)
	if err != nil {
		return empty, err
	}
	prior, found, err := receipts.Find(ctx, key)
	if err != nil {
		return empty, err
	}
	if found {
		if prior.Fingerprint != digest {
			return empty, &TaskClaimError{Code: "CONFLICT", Message: "Request ID was already used with different command parameters."}
		}
		body, err := aead.Open(nil, nil, prior.Body, coordinates)
		if err != nil {
			return empty, &TaskClaimError{Code: "CONFLICT", Message: "The enrollment receipt is unavailable to this Owner credential."}
		}
		defer clear(body)
		var out RuntimeIssuedEnrollment
		if err := json.Unmarshal(body, &out); err != nil {
			return empty, err
		}
		ok, err := active(out)
		if err != nil {
			return empty, err
		}
		if !ok {
			return empty, &TaskClaimError{Code: "CONFLICT", Message: "The original enrollment code is used or expired."}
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
	if err := receipts.Save(ctx, key, Receipt{Fingerprint: digest, Body: aead.Seal(nil, nil, body, coordinates)}); err != nil {
		return empty, err
	}
	return out, nil
}
