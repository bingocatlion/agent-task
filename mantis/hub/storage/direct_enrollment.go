// SPDX-License-Identifier: GPL-3.0-only
package storage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
)

const DirectEnrollmentKind = "direct-enrollment"

type RuntimeDirectEnrollment struct {
	RuntimeEnrollmentUse
	RequestID string
}

func directEnrollmentDigest(value string) string {
	digest := sha256.Sum256([]byte(value))
	return hex.EncodeToString(digest[:])
}

func DirectEnrollmentUnavailable() error {
	return &TaskClaimError{Code: "UNAUTHORIZED", Message: "Enrollment code or recovery proof is invalid or no longer available."}
}

// Record keeps the original credential sealed to the client's proof in the same
// transaction that consumes the invitation and activates the Agent.
func (in RuntimeDirectEnrollment) Record(ctx context.Context, project, scope string, receipts ReceiptWriter,
	active func(RuntimeRegistrationCredential, string) (bool, error), enroll func() (RuntimeRegistrationCredential, error)) (RuntimeRegistrationCredential, error) {
	if in.RequestID == "" {
		return enroll()
	}
	var zero RuntimeRegistrationCredential
	key := CommandKey{Project: project, Principal: "@invitation:" + directEnrollmentDigest(in.Code), Kind: DirectEnrollmentKind, RequestID: in.RequestID}
	aead, err := NewClaimReceiptCipher(sha256.Sum256([]byte("mantis/direct-enrollment-receipt/v1\x00" + in.Proof)))
	if err != nil {
		return zero, err
	}
	digest := directEnrollmentDigest(in.Name)
	prior, found, err := receipts.Find(ctx, key)
	if err != nil {
		return zero, err
	}
	if found {
		body, err := aead.Open(nil, nil, prior.Body, append(ClaimReceiptCoordinates("", key), prior.Fingerprint...))
		if err != nil {
			return zero, DirectEnrollmentUnavailable()
		}
		defer clear(body)
		var out RuntimeRegistrationCredential
		if err := json.Unmarshal(body, &out); err != nil {
			return zero, err
		}
		if out.Actor.Project != project || out.Actor.Scope != scope || out.Actor.Owner || out.Actor.Reviewer ||
			!ValidRuntimeIdentifier(out.Actor.ID) || out.Token == "" || out.Expires.IsZero() ||
			directEnrollmentDigest(out.Token) != prior.CredentialFingerprint || directEnrollmentDigest(out.Actor.Name) != prior.Fingerprint {
			return zero, DirectEnrollmentUnavailable()
		}
		ok, err := active(out, prior.CredentialFingerprint)
		if err != nil {
			return zero, err
		}
		if !ok {
			return zero, DirectEnrollmentUnavailable()
		}
		if prior.Fingerprint != digest {
			return zero, &TaskClaimError{Code: "CONFLICT", Message: "Request ID was already used with different enrollment parameters."}
		}
		return out, nil
	}
	out, err := enroll()
	if err != nil {
		return zero, err
	}
	body, err := json.Marshal(out)
	if err != nil {
		return zero, err
	}
	defer clear(body)
	receipt := Receipt{Fingerprint: digest, CredentialFingerprint: directEnrollmentDigest(out.Token),
		Body: aead.Seal(nil, nil, body, append(ClaimReceiptCoordinates("", key), digest...))}
	if err := receipts.Save(ctx, key, receipt); err != nil {
		return zero, err
	}
	return out, nil
}
