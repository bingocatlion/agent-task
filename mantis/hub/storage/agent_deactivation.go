// SPDX-License-Identifier: GPL-3.0-only
package storage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
)

const AgentDeactivationKind = "agent-deactivation"

type RuntimeAgentDeactivation struct {
	Tenant, AgentID string
	OwnerCredential string `json:"-"`
	RequestID       string
}

type AgentDeactivationReceipt struct {
	AgentID string `json:"agent_id"`
}

func agentDeactivationFingerprint(id string) string {
	digest := sha256.Sum256([]byte(id))
	return hex.EncodeToString(digest[:])
}

// Record preserves the original acknowledgment without disabling a replacement credential.
func (cmd RuntimeAgentDeactivation) Record(ctx context.Context, home string, receipts ReceiptWriter, deactivate func() error) error {
	if cmd.RequestID == "" {
		return deactivate()
	}
	if !ValidRuntimeIdentifier(home) || !ValidRuntimeIdentifier(cmd.RequestID) || !ValidRuntimeIdentifier(cmd.AgentID) || cmd.AgentID == "owner" {
		return &TaskClaimError{Code: "VALIDATION", Message: "Recoverable Agent deactivation requires a primary project and valid Agent and request IDs."}
	}
	key := CommandKey{Project: home, Principal: "@owner", Kind: AgentDeactivationKind, RequestID: cmd.RequestID}
	fingerprint := agentDeactivationFingerprint(cmd.AgentID)
	prior, found, err := receipts.Find(ctx, key)
	if err != nil {
		return err
	}
	if found {
		if prior.Fingerprint != fingerprint {
			return &TaskClaimError{Code: "CONFLICT", Message: "Request ID was already used with different command parameters."}
		}
		_, err := DecodeAgentDeactivationReceipt(key, prior)
		return err
	}
	if err := deactivate(); err != nil {
		return err
	}
	body, err := json.Marshal(AgentDeactivationReceipt{AgentID: cmd.AgentID})
	if err != nil {
		return err
	}
	return receipts.Save(ctx, key, Receipt{Fingerprint: fingerprint, Body: body})
}

func DecodeAgentDeactivationReceipt(key CommandKey, receipt Receipt) (AgentDeactivationReceipt, error) {
	var out AgentDeactivationReceipt
	if err := json.Unmarshal(receipt.Body, &out); err != nil {
		return out, err
	}
	if key.Kind != AgentDeactivationKind || key.Principal != "@owner" || !ValidRuntimeIdentifier(key.Project) ||
		!ValidRuntimeIdentifier(key.RequestID) || !ValidRuntimeIdentifier(out.AgentID) || out.AgentID == "owner" ||
		receipt.CredentialFingerprint != "" || receipt.Fingerprint != agentDeactivationFingerprint(out.AgentID) {
		return AgentDeactivationReceipt{}, errors.New("invalid Agent deactivation receipt")
	}
	return out, nil
}
