// SPDX-License-Identifier: GPL-3.0-only
package storage

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"time"
)

const (
	RuleSetCreationKind = "rule-set-create"
	RuleDraftWriteKind  = "rule-draft-write"
)

// RuleCatalogReceiptKey scopes commands to a rule set, including unbound rule sets.
type RuleCatalogReceiptKey struct {
	RuleSet, Principal, Kind, RequestID string
}

type RuleCatalogReceiptWriter interface {
	Find(context.Context, RuleCatalogReceiptKey) (Receipt, bool, error)
	Save(context.Context, RuleCatalogReceiptKey, Receipt) error
}

func IsRuleCatalogReceipt(kind string) bool {
	return kind == RuleSetCreationKind || kind == RuleDraftWriteKind
}

type ruleCatalogAcknowledgment struct {
	Author    string    `json:"author"`
	CreatedAt time.Time `json:"created_at"`
	Version   int       `json:"version,omitempty"`
}

func (in RuleSetInput) RecordCreation(ctx context.Context, receipts RuleCatalogReceiptWriter, defaults string,
	create func(RuleSetInput) (RuleSet, error)) (RuleSet, error) {
	if in.RequestID == "" {
		return create(in)
	}
	key := RuleCatalogReceiptKey{in.Slug, "@owner", RuleSetCreationKind, in.RequestID}
	in.RequestID = ""
	parameters := struct {
		Name, Defaults string
		Global         bool
	}{in.Name, defaults, in.Global}
	ack, err := recordRuleCatalog(ctx, key, receipts, parameters, func() (ruleCatalogAcknowledgment, error) {
		out, err := create(in)
		return ruleCatalogAcknowledgment{Author: out.Author, CreatedAt: out.CreatedAt}, err
	})
	if err != nil {
		return RuleSet{}, err
	}
	return RuleSet{RuleSetInput: in, Author: ack.Author, CreatedAt: ack.CreatedAt}, nil
}

// RecordDraft requires current draft access and the original delegated bearer.
func (in RuleFileInput) RecordDraft(ctx context.Context, receipts RuleCatalogReceiptWriter, actor RuntimeActor, credentialHash,
	selector string, template bool, write func() (RuleFileVersion, error)) (RuleFileVersion, error) {
	if in.RequestID == "" {
		return write()
	}
	principal, project := actor.ID, actor.Project
	if actor.Owner {
		principal, project, credentialHash = "@owner", "", ""
	} else if principal == "owner" || !ValidRuntimeIdentifier(principal) || !ValidRuntimeIdentifier(project) || !ValidSHA256(credentialHash) {
		return RuleFileVersion{}, &TaskClaimError{Code: "FORBIDDEN", Message: "A valid delegated credential is required."}
	}
	key := RuleCatalogReceiptKey{in.RuleSet, principal, RuleDraftWriteKind, in.RequestID}
	in.RequestID = ""
	parameters := struct {
		Input                             RuleFileInput
		Project, CredentialHash, Selector string
		Template                          bool
	}{in, project, credentialHash, selector, template}
	ack, err := recordRuleCatalog(ctx, key, receipts, parameters, func() (ruleCatalogAcknowledgment, error) {
		out, err := write()
		return ruleCatalogAcknowledgment{Author: out.Author, CreatedAt: out.CreatedAt, Version: out.Version}, err
	})
	if err != nil {
		return RuleFileVersion{}, err
	}
	return RuleFileVersion{RuleDelivery: in.RuleDelivery, RuleSet: in.RuleSet, LogicalPath: in.LogicalPath, Target: in.Target,
		MergeMode: in.MergeMode, Body: in.Body, Version: ack.Version, Author: ack.Author, CreatedAt: ack.CreatedAt,
		AppliesToLabels: in.AppliesToLabels, Template: template}, nil
}

func recordRuleCatalog(ctx context.Context, key RuleCatalogReceiptKey, receipts RuleCatalogReceiptWriter, parameters any,
	change func() (ruleCatalogAcknowledgment, error)) (ruleCatalogAcknowledgment, error) {
	if !ValidRuntimeIdentifier(key.RuleSet) || !ValidRuntimeIdentifier(key.RequestID) {
		return ruleCatalogAcknowledgment{}, &TaskClaimError{Code: "VALIDATION", Message: "Supply a valid rule set and request ID."}
	}
	return recordCommandReceipt(ctx, key, receipts, parameters, ValidateRuleCatalogReceipt, change)
}

func ValidateRuleCatalogReceipt(key RuleCatalogReceiptKey, receipt Receipt) error {
	invalid := errors.New("invalid rule catalog receipt")
	if (!IsRuleCatalogReceipt(key.Kind) && key.Kind != LegacyRulePublishKind) || !ValidRuntimeIdentifier(key.RuleSet) || !ValidRuntimeIdentifier(key.RequestID) ||
		!ValidSHA256(receipt.Fingerprint) || receipt.CredentialFingerprint != "" {
		return invalid
	}
	var ack ruleCatalogAcknowledgment
	decoder := json.NewDecoder(bytes.NewReader(receipt.Body))
	decoder.DisallowUnknownFields()
	if !json.Valid(receipt.Body) || decoder.Decode(&ack) != nil || ack.CreatedAt.IsZero() || !ValidRuntimeIdentifier(ack.Author) {
		return invalid
	}
	switch key.Kind {
	case RuleSetCreationKind:
		if key.Principal != "@owner" || ack.Version != 0 {
			return invalid
		}
	case LegacyRulePublishKind:
		if key.Principal != "@owner" || ack.Version < 1 {
			return invalid
		}
	default:
		if ack.Version < 1 || (key.Principal != "@owner" && (key.Principal == "owner" || key.Principal != ack.Author)) {
			return invalid
		}
	}
	return nil
}
