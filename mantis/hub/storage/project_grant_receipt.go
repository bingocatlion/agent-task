// SPDX-License-Identifier: GPL-3.0-only
package storage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
)

const ProjectGrantKind = "agent-project-grant"

type ProjectGrantCommand struct {
	AgentID         string
	Grant           AgentProjectGrant
	ExpectedVersion int64
	RequestID       string
}

type ProjectGrantReceipt struct {
	AgentID         string            `json:"agent_id"`
	ExpectedVersion int64             `json:"expected_version"`
	Grant           AgentProjectGrant `json:"grant"`
}

// MatchesGrant verifies that a snapshot contains the same grant at the saved or a later revision.
func (r ProjectGrantReceipt) MatchesGrant(current AgentProjectGrant) bool {
	return current.Project == r.Grant.Project && current.Primary == r.Grant.Primary &&
		(current.Version > r.Grant.Version || current == r.Grant)
}

func (cmd ProjectGrantCommand) fingerprint() string {
	scope, reviewer := cmd.Grant.Scope, cmd.Grant.Reviewer
	if !cmd.Grant.Enabled {
		scope, reviewer = "", false
	}
	input := fmt.Sprintf("%s\x00%s\x00%d\x00%t\x00%s\x00%t", cmd.Grant.Project, cmd.AgentID,
		cmd.ExpectedVersion, cmd.Grant.Enabled, scope, reviewer)
	digest := sha256.Sum256([]byte(input))
	return hex.EncodeToString(digest[:])
}

// Record replays the original revision without reapplying its authorization or revocation effects.
func (cmd ProjectGrantCommand) Record(ctx context.Context, receipts ReceiptWriter, change func() (AgentProjectGrant, error)) (AgentProjectGrant, error) {
	if cmd.RequestID == "" {
		return change()
	}
	var zero AgentProjectGrant
	if !ValidRuntimeIdentifier(cmd.RequestID) {
		return zero, &TaskClaimError{Code: "VALIDATION", Message: "Supply a valid request ID."}
	}
	key := CommandKey{Project: cmd.Grant.Project, Principal: "@owner", Kind: ProjectGrantKind, RequestID: cmd.RequestID}
	fingerprint := cmd.fingerprint()
	prior, found, err := receipts.Find(ctx, key)
	if err != nil {
		return zero, err
	}
	if found {
		if prior.Fingerprint != fingerprint {
			return zero, &TaskClaimError{Code: "CONFLICT", Message: "Request ID was already used with different command parameters."}
		}
		saved, err := DecodeProjectGrantReceipt(key, prior)
		return saved.Grant, err
	}
	grant, err := change()
	if err != nil {
		return zero, err
	}
	body, err := json.Marshal(ProjectGrantReceipt{AgentID: cmd.AgentID, ExpectedVersion: cmd.ExpectedVersion, Grant: grant})
	if err != nil {
		return zero, err
	}
	receipt := Receipt{Fingerprint: fingerprint, Body: body}
	if _, err := DecodeProjectGrantReceipt(key, receipt); err != nil {
		return zero, err
	}
	if err := receipts.Save(ctx, key, receipt); err != nil {
		return zero, err
	}
	return grant, nil
}

// DecodeProjectGrantReceipt checks the historical response and the command coordinates independently of current access.
func DecodeProjectGrantReceipt(key CommandKey, prior Receipt) (ProjectGrantReceipt, error) {
	var out ProjectGrantReceipt
	if err := json.Unmarshal(prior.Body, &out); err != nil {
		return ProjectGrantReceipt{}, err
	}
	g := out.Grant
	cmd := ProjectGrantCommand{AgentID: out.AgentID, Grant: g, ExpectedVersion: out.ExpectedVersion, RequestID: key.RequestID}
	validScope := g.Scope == "read" || g.Scope == "write" || g.Scope == "admin"
	if key.Kind != ProjectGrantKind || key.Principal != "@owner" || !ValidRuntimeIdentifier(key.Project) || !ValidRuntimeIdentifier(key.RequestID) ||
		g.Project != key.Project || !ValidRuntimeIdentifier(out.AgentID) || !validScope || (g.Reviewer && g.Scope != "read") ||
		(g.Primary && !g.Enabled) || out.ExpectedVersion < 0 || g.Version < 1 || g.Version < out.ExpectedVersion ||
		g.Version-out.ExpectedVersion > 1 || prior.CredentialFingerprint != "" || prior.Fingerprint != cmd.fingerprint() {
		return ProjectGrantReceipt{}, errors.New("invalid Agent project grant receipt")
	}
	return out, nil
}
