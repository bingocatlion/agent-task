// SPDX-License-Identifier: GPL-3.0-only
package storage

import (
	"crypto/subtle"
	"encoding/json"
	"errors"
)

// RegistrationReference is the only result returned to a registration applicant.
type RegistrationReference struct {
	ID string `json:"registration_id"`
}

// RegistrationSubmissionKind identifies an invitation consumption receipt.
const RegistrationSubmissionKind = "registration-submit"

func RegistrationSubmissionKey(project, invitationDigest, requestID string) CommandKey {
	return CommandKey{Project: project, Principal: "@invitation:" + invitationDigest,
		Kind: RegistrationSubmissionKind, RequestID: requestID}
}

// RecoverRegistrationSubmission checks the original proof before returning the reference.
func RecoverRegistrationSubmission(receipt Receipt, proofDigest, nameDigest string) (RegistrationReference, error) {
	var ref RegistrationReference
	if subtle.ConstantTimeCompare([]byte(receipt.CredentialFingerprint), []byte(proofDigest)) != 1 {
		return ref, &TaskClaimError{Code: "UNAUTHORIZED", Message: "Enrollment code is invalid or already used."}
	}
	if receipt.Fingerprint != nameDigest {
		return ref, &TaskClaimError{Code: "CONFLICT", Message: "Request ID was already used with different command parameters."}
	}
	if err := json.Unmarshal(receipt.Body, &ref); err != nil {
		return ref, err
	}
	if ref.ID == "" {
		return ref, errors.New("registration submission receipt has no reference")
	}
	return ref, nil
}
