// SPDX-License-Identifier: GPL-3.0-only
package storage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"slices"
)

const RefPolicyKind = "replace-ref-policy"

// RefPolicyCommand replaces the grant set at the policy's expected version.
type RefPolicyCommand struct {
	Policy    RuntimeRefPolicy
	RequestID string
}

type RefPolicyReceipt struct {
	Repository string
	Policy     RuntimeRefPolicy
}

func (c RefPolicyCommand) ReceiptKey(project string) CommandKey {
	return CommandKey{Project: project, Principal: "@owner", Kind: RefPolicyKind, RequestID: c.RequestID}
}

// Fingerprint sorts each grant for hashing without modifying the caller's input.
func (c RefPolicyCommand) Fingerprint(repository string) (string, error) {
	if err := ValidateRuntimeRefPolicy(c.Policy); err != nil {
		return "", err
	}
	if c.RequestID == "" {
		return "", nil
	}
	if !runtimeIdentifier.MatchString(c.RequestID) {
		return "", &TaskClaimError{Code: "VALIDATION", Message: "Supply a valid ref policy request ID."}
	}
	canonical := RuntimeRefPolicy{Version: c.Policy.Version, Mode: c.Policy.Mode, Grants: make(map[string][]string, len(c.Policy.Grants))}
	for agent, branches := range c.Policy.Grants {
		canonical.Grants[agent] = slices.Clone(branches)
		slices.Sort(canonical.Grants[agent])
	}
	body, err := json.Marshal(RefPolicyReceipt{Repository: repository, Policy: canonical})
	if err != nil {
		return "", err
	}
	digest := sha256.Sum256(body)
	return hex.EncodeToString(digest[:]), nil
}

func FindRefPolicyReceipt(ctx context.Context, receipts ReceiptWriter, key CommandKey, repository, fingerprint string) (RuntimeRefPolicy, bool, error) {
	var empty RuntimeRefPolicy
	if key.RequestID == "" {
		return empty, false, nil
	}
	saved, found, err := receipts.Find(ctx, key)
	if err != nil || !found {
		return empty, found, err
	}
	if saved.Fingerprint != fingerprint {
		return empty, true, &TaskClaimError{Code: "CONFLICT", Message: "Request ID was already used with a different ref policy."}
	}
	var result RefPolicyReceipt
	if err := json.Unmarshal(saved.Body, &result); err != nil {
		return empty, true, err
	}
	policy, err := MatchRefPolicyReceipt(result, repository)
	return policy, true, err
}

func MatchRefPolicyReceipt(result RefPolicyReceipt, repository string) (RuntimeRefPolicy, error) {
	if result.Repository != repository || !runtimeIdentifier.MatchString(repository) ||
		result.Policy.Version <= 0 || result.Policy.Grants == nil || ValidateRuntimeRefPolicy(result.Policy) != nil {
		return RuntimeRefPolicy{}, &TaskClaimError{Code: "INTERNAL", Message: "Stored ref policy has invalid receipt coordinates or grants."}
	}
	return result.Policy, nil
}

func SaveRefPolicyReceipt(ctx context.Context, receipts ReceiptWriter, key CommandKey, repository, fingerprint string, policy RuntimeRefPolicy) error {
	if key.RequestID == "" {
		return nil
	}
	body, err := json.Marshal(RefPolicyReceipt{Repository: repository, Policy: policy})
	if err != nil {
		return err
	}
	return receipts.Save(ctx, key, Receipt{Fingerprint: fingerprint, Body: body})
}
