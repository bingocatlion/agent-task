// SPDX-License-Identifier: GPL-3.0-only
package storage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"time"
)

const AgentCreationKind = "agent-creation"

// RuntimeAgentCreation returns the original primary credential, which can differ from the generated draft on replay.
type RuntimeAgentCreation struct {
	RuntimeAgentDraft
	RequestID string
	Session   *RuntimeSessionRegistration
}

// InitialAgentCredential gives all backends the same response for the first credential generation.
func InitialAgentCredential(actor RuntimeActor, bearer string, expires time.Time) RuntimeIssuedCredential {
	return RuntimeIssuedCredential{RuntimeCredentialMetadata: RuntimeCredentialMetadata{
		Actor: actor, TokenID: actor.ID, Generation: 1, Expires: expires,
	}, Token: bearer}
}

// Record persists an encrypted response while the caller holds the same authorization and write fence as creation.
func (cmd RuntimeAgentCreation) Record(ctx context.Context, receipts ReceiptWriter, ownerKey [32]byte,
	active func(RuntimeIssuedCredential) (bool, error), create func() (RuntimeIssuedCredential, error)) (RuntimeIssuedCredential, error) {
	if cmd.RequestID == "" {
		return create()
	}
	var empty RuntimeIssuedCredential
	if !ValidRuntimeIdentifier(cmd.RequestID) || !ValidRuntimeIdentifier(cmd.Project) {
		return empty, &TaskClaimError{Code: "VALIDATION", Message: "Supply a valid project and request ID."}
	}
	if ownerKey == ([32]byte{}) {
		return empty, &TaskClaimError{Code: "FORBIDDEN", Message: "An authenticated Owner is required for recoverable Agent creation."}
	}
	params, err := json.Marshal(struct {
		Name, Scope string
		Reviewer    bool
		Session     *RuntimeSessionRegistration `json:"Session,omitempty"`
	}{cmd.Name, cmd.Scope, cmd.Reviewer, cmd.Session})
	if err != nil {
		return empty, err
	}
	digest := sha256.Sum256(params)
	fingerprint := hex.EncodeToString(digest[:])
	key := CommandKey{Project: cmd.Project, Principal: "@owner", Kind: AgentCreationKind, RequestID: cmd.RequestID}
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
			return empty, &TaskClaimError{Code: "CONFLICT", Message: "The creation receipt is unavailable to this Owner credential."}
		}
		defer clear(body)
		var out RuntimeIssuedCredential
		if err := json.Unmarshal(body, &out); err != nil {
			return empty, err
		}
		if !cmd.validReceipt(out) {
			return empty, &TaskClaimError{Code: "CONFLICT", Message: "The creation receipt does not match the requested Agent."}
		}
		ok, err := active(out)
		if err != nil {
			return empty, err
		}
		if !ok {
			return empty, &TaskClaimError{Code: "CONFLICT", Message: "The originally issued primary credential is no longer active."}
		}
		return out, nil
	}
	out, err := create()
	if err != nil {
		return empty, err
	}
	if !cmd.validReceipt(out) {
		return empty, &TaskClaimError{Code: "CONFLICT", Message: "The created Agent does not match the request."}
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

func (cmd RuntimeAgentCreation) validReceipt(out RuntimeIssuedCredential) bool {
	a := out.Actor
	return ValidRuntimeIdentifier(a.ID) && a.ID != "owner" && !a.Owner && a.Project == cmd.Project && a.Name == cmd.Name &&
		a.Scope == cmd.Scope && a.Reviewer == cmd.Reviewer && out.TokenID == a.ID && out.Generation == 1 && out.Token != "" && !out.Expires.IsZero()
}
