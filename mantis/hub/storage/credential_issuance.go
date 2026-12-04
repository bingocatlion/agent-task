// SPDX-License-Identifier: GPL-3.0-only
package storage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
)

const CredentialIssuanceKind = "credential-issuance"

// RecordIssuance persists an encrypted issuance receipt within the credential transaction.
// home identifies the Agent's primary project and project is the effective credential scope.
func (in RuntimeCredentialChange) RecordIssuance(ctx context.Context, home, project string, receipts ReceiptWriter,
	ownerKey [32]byte, active func(RuntimeIssuedCredential) (bool, error), issue func() (RuntimeIssuedCredential, error)) (RuntimeIssuedCredential, error) {
	if in.RequestID == "" {
		return issue()
	}
	var empty RuntimeIssuedCredential
	if ownerKey == ([32]byte{}) {
		return empty, &TaskClaimError{Code: "FORBIDDEN", Message: "An authenticated Owner is required for recoverable issuance."}
	}
	if !ValidRuntimeIdentifier(home) || !ValidRuntimeIdentifier(project) {
		return empty, &TaskClaimError{Code: "VALIDATION", Message: "Recoverable issuance requires a primary and target project."}
	}
	params, err := json.Marshal(struct {
		Agent, Project, Label, Channel, Policy string
		LifetimeNanos                          int64
	}{in.AgentID, project, in.Label, in.Channel, in.PermissionPolicy, int64(in.Lifetime)})
	if err != nil {
		return empty, err
	}
	digest := sha256.Sum256(params)
	fingerprint := hex.EncodeToString(digest[:])
	key := CommandKey{Project: home, Principal: "@owner", Kind: CredentialIssuanceKind, RequestID: in.RequestID}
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
		if prior.Fingerprint != fingerprint {
			return empty, &TaskClaimError{Code: "CONFLICT", Message: "Request ID was already used with different command parameters."}
		}
		body, err := aead.Open(nil, nil, prior.Body, coordinates)
		if err != nil {
			return empty, &TaskClaimError{Code: "CONFLICT", Message: "The issuance receipt is unavailable to this Owner credential."}
		}
		defer clear(body)
		var out RuntimeIssuedCredential
		if err := json.Unmarshal(body, &out); err != nil {
			return empty, err
		}
		if out.Actor.ID != in.AgentID || out.Actor.Project != project || out.TokenID == "" || out.Token == "" {
			return empty, &TaskClaimError{Code: "CONFLICT", Message: "The issuance receipt does not match the requested credential."}
		}
		ok, err := active(out)
		if err != nil {
			return empty, err
		}
		if !ok {
			return empty, &TaskClaimError{Code: "CONFLICT", Message: "The originally issued credential is no longer active."}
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
	if err := receipts.Save(ctx, key, Receipt{Fingerprint: fingerprint, Body: aead.Seal(nil, nil, body, coordinates)}); err != nil {
		return empty, err
	}
	return out, nil
}
