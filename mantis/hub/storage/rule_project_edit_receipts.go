// SPDX-License-Identifier: GPL-3.0-only
package storage

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
)

const (
	RuleBindingWriteKind   = "rule-binding-write"
	RuleVariablesWriteKind = "rule-variables-write"
	RuleGrantWriteKind     = "rule-grant-write"
	RuleOverrideWriteKind  = "rule-override-write"
)

func IsRuleProjectEditReceipt(kind string) bool {
	switch kind {
	case RuleBindingWriteKind, RuleVariablesWriteKind, RuleGrantWriteKind, RuleOverrideWriteKind, LegacyRuleBindingKind:
		return true
	default:
		return false
	}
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

func (in RuleGrantInput) Record(ctx context.Context, receipts ReceiptWriter, change func() (RuleGrant, error)) (RuleGrant, error) {
	key := CommandKey{Project: in.Project, Principal: "@owner", Kind: RuleGrantWriteKind, RequestID: in.RequestID}
	in.RequestID = ""
	return recordRuleProjectEdit(ctx, key, receipts, in, change)
}

type ruleOverrideAcknowledgment struct {
	Version  int   `json:"version"`
	Template *bool `json:"template,omitempty"`
}

// Record requires current rule authorization even for a replay. A delegated receipt
// also binds the request to the original credential, without retaining the rule body.
func (in RuleOverrideInput) Record(ctx context.Context, receipts ReceiptWriter, actor RuntimeActor, credentialHash string,
	template bool, change func(RuleOverrideInput) (RuleOverride, error)) (RuleOverride, error) {
	if in.RequestID == "" {
		return change(in)
	}
	principal := actor.ID
	if actor.Owner {
		principal, credentialHash = "@owner", ""
	} else if principal == "owner" || !ValidRuntimeIdentifier(principal) || !ValidSHA256(credentialHash) {
		return RuleOverride{}, &TaskClaimError{Code: "FORBIDDEN", Message: "A valid delegated credential is required."}
	}
	key := CommandKey{Project: in.Project, Principal: principal, Kind: RuleOverrideWriteKind, RequestID: in.RequestID}
	in.RequestID = ""
	parameters := struct {
		Input          RuleOverrideInput
		CredentialHash string
		Template       bool
	}{in, credentialHash, template}
	ack, err := recordRuleProjectEdit(ctx, key, receipts, parameters, func() (ruleOverrideAcknowledgment, error) {
		result, err := change(in)
		return ruleOverrideAcknowledgment{Version: result.Version, Template: result.Template}, err
	})
	if err != nil {
		return RuleOverride{}, err
	}
	in.Template = ack.Template
	return RuleOverride{RuleOverrideInput: in, Version: ack.Version}, nil
}

func recordRuleProjectEdit[T any](ctx context.Context, key CommandKey, receipts ReceiptWriter, parameters any, change func() (T, error)) (T, error) {
	if key.RequestID == "" {
		return change()
	}
	var zero T
	if !ValidRuntimeIdentifier(key.Project) || !ValidRuntimeIdentifier(key.RequestID) {
		return zero, &TaskClaimError{Code: "VALIDATION", Message: "Supply a valid project and request ID."}
	}
	return recordRuleCommand(ctx, key, receipts, parameters, ValidateRuleProjectEditReceipt, change)
}

type ruleReceiptWriter[K any] interface {
	Find(context.Context, K) (Receipt, bool, error)
	Save(context.Context, K, Receipt) error
}

func recordRuleCommand[K any, T any](ctx context.Context, key K, receipts ruleReceiptWriter[K], parameters any,
	validate func(K, Receipt) error, change func() (T, error)) (T, error) {
	var zero T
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
		if err := validate(key, prior); err != nil {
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
	if err := validate(key, receipt); err != nil {
		return zero, err
	}
	if err := receipts.Save(ctx, key, receipt); err != nil {
		return zero, err
	}
	return result, nil
}

func ValidateRuleProjectEditReceipt(key CommandKey, receipt Receipt) error {
	invalid := errors.New("invalid project rule edit receipt")
	delegatedOverride := key.Kind == RuleOverrideWriteKind && key.Principal != "owner" && ValidRuntimeIdentifier(key.Principal)
	if (key.Principal != "@owner" && !delegatedOverride) || !ValidRuntimeIdentifier(key.Project) || !ValidRuntimeIdentifier(key.RequestID) ||
		!ValidSHA256(receipt.Fingerprint) || receipt.CredentialFingerprint != "" {
		return invalid
	}
	switch key.Kind {
	case LegacyRuleBindingKind:
		var result RuleBinding
		if err := json.Unmarshal(receipt.Body, &result); err != nil {
			return err
		}
		if result.Project != key.Project || !ValidRuntimeIdentifier(result.Slug) || result.RequestID != "" ||
			(result.Version != nil && *result.Version < 1) {
			return invalid
		}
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
	case RuleGrantWriteKind:
		var result RuleGrant
		if err := json.Unmarshal(receipt.Body, &result); err != nil {
			return err
		}
		draft := result.Resource == RuleSetResource && result.Action == EditRuleDraft
		override := result.Resource == ProjectRuleResource && result.Action == EditRuleOverride && result.ResourceID == key.Project
		if result.Project != key.Project || !ValidRuntimeIdentifier(result.AgentID) || !ValidRuntimeIdentifier(result.ResourceID) ||
			result.Version < 1 || (result.Channel != CredentialChannelMCP && result.Channel != CredentialChannelREST) || (!draft && !override) {
			return invalid
		}
	case RuleOverrideWriteKind:
		var result ruleOverrideAcknowledgment
		decoder := json.NewDecoder(bytes.NewReader(receipt.Body))
		decoder.DisallowUnknownFields()
		if !json.Valid(receipt.Body) || decoder.Decode(&result) != nil || result.Version < 1 {
			return invalid
		}
	default:
		return invalid
	}
	return nil
}
