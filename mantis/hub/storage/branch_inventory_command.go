// SPDX-License-Identifier: GPL-3.0-only
package storage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
)

// BranchInventoryKind identifies a complete, versioned repository observation.
const BranchInventoryKind = "publish-branch-inventory"

// BranchInventoryCommand is the portable write contract for an observed set of Git heads.
type BranchInventoryCommand struct {
	ExpectedVersion int64
	DefaultBranch   string
	Branches        []RepositoryBranch
	RequestID       string
}

// PreparedBranchInventory holds the validated observation in storage and fingerprint order.
type PreparedBranchInventory struct {
	BranchInventoryCommand
	BranchJSON  []byte
	Fingerprint string
}

// BranchInventoryReceipt preserves the repository identity and its original inventory.
type BranchInventoryReceipt struct {
	Repository string
	Inventory  RuntimeBranchInventory
}

// Prepare normalizes the observation and binds its fingerprint to the repository.
func (c BranchInventoryCommand) Prepare(repository string) (PreparedBranchInventory, error) {
	var out PreparedBranchInventory
	if c.RequestID != "" && !runtimeIdentifier.MatchString(c.RequestID) {
		return out, &TaskClaimError{Code: "VALIDATION", Message: "Supply a valid branch observation request ID."}
	}
	ordered, body, err := NormalizeBranchObservation(c.ExpectedVersion, c.DefaultBranch, c.Branches)
	if err != nil {
		return out, err
	}
	c.Branches = ordered
	out.BranchInventoryCommand, out.BranchJSON = c, body
	if c.RequestID == "" {
		return out, nil
	}
	encoded, err := json.Marshal(struct {
		Repository, DefaultBranch string
		ExpectedVersion           int64
		Branches                  json.RawMessage
	}{repository, c.DefaultBranch, c.ExpectedVersion, body})
	if err != nil {
		return out, err
	}
	digest := sha256.Sum256(encoded)
	out.Fingerprint = hex.EncodeToString(digest[:])
	return out, nil
}

// ReceiptKey scopes the observation to the project's Owner and the original request.
func (c BranchInventoryCommand) ReceiptKey(project string) CommandKey {
	return CommandKey{Project: project, Principal: "@owner", Kind: BranchInventoryKind, RequestID: c.RequestID}
}

// FindBranchInventoryReceipt retrieves a completed observation before checking the current version.
func FindBranchInventoryReceipt(ctx context.Context, receipts ReceiptWriter, key CommandKey, repository, fingerprint string) (RuntimeBranchInventory, bool, error) {
	var out RuntimeBranchInventory
	if key.RequestID == "" {
		return out, false, nil
	}
	saved, found, err := receipts.Find(ctx, key)
	if err != nil || !found {
		return out, found, err
	}
	if saved.Fingerprint != fingerprint {
		return out, true, &TaskClaimError{Code: "CONFLICT", Message: "Request ID was already used with a different branch observation."}
	}
	var result BranchInventoryReceipt
	if err := json.Unmarshal(saved.Body, &result); err != nil {
		return out, true, err
	}
	result, err = MatchBranchInventoryReceipt(result, repository)
	return result.Inventory, true, err
}

// MatchBranchInventoryReceipt confirms the stored result belongs to the authorized repository.
func MatchBranchInventoryReceipt(result BranchInventoryReceipt, repository string) (BranchInventoryReceipt, error) {
	if result.Repository != repository || !runtimeIdentifier.MatchString(repository) ||
		result.Inventory.Version <= 0 || result.Inventory.ObservedAt == nil || result.Inventory.ObservedAt.IsZero() {
		return BranchInventoryReceipt{}, &TaskClaimError{Code: "INTERNAL", Message: "Stored branch observation has invalid receipt coordinates."}
	}
	return result, nil
}

// SaveBranchInventoryReceipt persists the original inventory even after new observations supersede it.
func SaveBranchInventoryReceipt(ctx context.Context, receipts ReceiptWriter, key CommandKey, repository, fingerprint string, inventory RuntimeBranchInventory) error {
	body, err := json.Marshal(BranchInventoryReceipt{Repository: repository, Inventory: inventory})
	if err != nil {
		return err
	}
	return receipts.Save(ctx, key, Receipt{Fingerprint: fingerprint, Body: body})
}
