// SPDX-License-Identifier: GPL-3.0-only
package storage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
)

const (
	RuleBindingWriteKind   = "rule-binding-write"
	RuleVariablesWriteKind = "rule-variables-write"
)

func IsRuleProjectEditReceipt(kind string) bool {
	return kind == RuleBindingWriteKind || kind == RuleVariablesWriteKind
}

// BindingValue returns the stored binding without transient command fields.
func (in RuleSetBinding) BindingValue() RuleSetBinding {
	in.Expected, in.RequestID = nil, ""
	return in
}

func (in RuleSetBinding) Record(ctx context.Context, receipts ReceiptWriter, remove bool, change func() (RuleSetBinding, error)) (RuleSetBinding, error) {
	key := CommandKey{Project: in.Project, Principal: "@owner", Kind: RuleBindingWriteKind, RequestID: in.RequestID}
	in.RequestID = ""
	parameters := struct {
		RuleSetBinding
		Remove bool `json:"remove"`
	}{in, remove}
	return recordRuleProjectEdit(ctx, key, receipts, parameters, change)
}

func (in ProjectRuleVariablesInput) Record(ctx context.Context, receipts ReceiptWriter, raw string, change func() (ProjectRuleVariables, error)) (ProjectRuleVariables, error) {
	key := CommandKey{Project: in.Project, Principal: "@owner", Kind: RuleVariablesWriteKind, RequestID: in.RequestID}
	parameters := struct {
		Name             string
		Variables        string
		ExpectedRevision *int
	}{in.Name, raw, in.ExpectedRevision}
	return recordRuleProjectEdit(ctx, key, receipts, parameters, change)
}

func recordRuleProjectEdit[T any](ctx context.Context, key CommandKey, receipts ReceiptWriter, parameters any, change func() (T, error)) (T, error) {
	if key.RequestID == "" {
		return change()
	}
	var zero T
	if !ValidRuntimeIdentifier(key.Project) || !ValidRuntimeIdentifier(key.RequestID) {
		return zero, &TaskClaimError{Code: "VALIDATION", Message: "Supply a valid project and request ID."}
	}
	input, err := json.Marshal(parameters)
	if err != nil {
		return zero, err
	}
	digest := sha256.Sum256(input)
	fingerprint := hex.EncodeToString(digest[:])
	prior, found, err := receipts.Find(ctx, key)
	if err != nil {
		return zero, err
	}
	if found {
		if prior.Fingerprint != fingerprint {
			return zero, &TaskClaimError{Code: "CONFLICT", Message: "Request ID was already used with different command parameters."}
		}
		if err := ValidateRuleProjectEditReceipt(key, prior); err != nil {
			return zero, err
		}
		var result T
		if err := json.Unmarshal(prior.Body, &result); err != nil {
			return zero, err
		}
		return result, nil
	}
	result, err := change()
	if err != nil {
		return zero, err
	}
	body, err := json.Marshal(result)
	if err != nil {
		return zero, err
	}
	receipt := Receipt{Fingerprint: fingerprint, Body: body}
	if err := ValidateRuleProjectEditReceipt(key, receipt); err != nil {
		return zero, err
	}
	if err := receipts.Save(ctx, key, receipt); err != nil {
		return zero, err
	}
	return result, nil
}

func ValidateRuleProjectEditReceipt(key CommandKey, receipt Receipt) error {
	invalid := errors.New("invalid project rule edit receipt")
	if key.Principal != "@owner" || !ValidRuntimeIdentifier(key.Project) || !ValidRuntimeIdentifier(key.RequestID) ||
		!ValidSHA256(receipt.Fingerprint) || receipt.CredentialFingerprint != "" {
		return invalid
	}
	switch key.Kind {
	case RuleBindingWriteKind:
		var result RuleSetBinding
		if err := json.Unmarshal(receipt.Body, &result); err != nil {
			return err
		}
		if result.Project != key.Project || !ValidRuntimeIdentifier(result.RuleSet) || result.RequestID != "" || result.Expected != nil ||
			(result.RepositoryID != "" && !ValidRuntimeIdentifier(result.RepositoryID)) ||
			(result.PinnedRelease != nil && *result.PinnedRelease < 1) {
			return invalid
		}
	case RuleVariablesWriteKind:
		var result ProjectRuleVariables
		if err := json.Unmarshal(receipt.Body, &result); err != nil {
			return err
		}
		if result.Project != key.Project || result.Revision < 1 || result.Name == "" || len(result.Name) > 256 || result.Variables == nil {
			return invalid
		}
	default:
		return invalid
	}
	return nil
}
