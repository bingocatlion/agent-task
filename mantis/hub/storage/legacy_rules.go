// SPDX-License-Identifier: GPL-3.0-only
package storage

import (
	"context"
	"encoding/json"
	"errors"
	"time"
)

type RuleInput struct {
	Slug      string `json:"slug"`
	Body      string `json:"body"`
	RequestID string `json:"request_id,omitempty" db:"-"`
}

type RuleBinding struct {
	Project   string `json:"project"`
	Slug      string `json:"slug"`
	Version   *int   `json:"version,omitempty"`
	Priority  int    `json:"priority,omitempty"`
	RequestID string `json:"request_id,omitempty" db:"-"`
}

const (
	LegacyRulePublishKind = "legacy-rule-publish"
	LegacyRuleBindingKind = "legacy-rule-bind"
)

// RecordPublication retains immutable revision metadata. The caller supplies
// the original literal rule body when replaying a publication.
func (in RuleInput) RecordPublication(ctx context.Context, receipts RuleCatalogReceiptWriter, publish func(RuleInput) (Rule, error)) (Rule, error) {
	if in.RequestID == "" {
		return publish(in)
	}
	key := RuleCatalogReceiptKey{RuleSet: in.Slug, Principal: "@owner", Kind: LegacyRulePublishKind, RequestID: in.RequestID}
	in.RequestID = ""
	ack, err := recordRuleCatalog(ctx, key, receipts, in, func() (ruleCatalogAcknowledgment, error) {
		out, err := publish(in)
		return ruleCatalogAcknowledgment{Author: out.Author, CreatedAt: out.Created, Version: out.Version}, err
	})
	if err != nil {
		return Rule{}, err
	}
	return Rule{RuleInput: in, Author: ack.Author, Created: ack.CreatedAt, Version: ack.Version}, nil
}

func (in RuleBinding) Record(ctx context.Context, receipts ReceiptWriter, bind func(RuleBinding) (RuleBinding, error)) (RuleBinding, error) {
	key := CommandKey{Project: in.Project, Principal: "@owner", Kind: LegacyRuleBindingKind, RequestID: in.RequestID}
	in.RequestID = ""
	return recordRuleProjectEdit(ctx, key, receipts, in, func() (RuleBinding, error) { return bind(in) })
}

func ValidateLegacyRuleReceipts(rules []Rule, receipts []RuntimeArchiveRuleCatalogReceipt) error {
	if len(receipts) == 0 {
		return nil
	}
	revisions := make(map[RuleVersionReference]string, len(rules))
	for _, rule := range rules {
		revisions[RuleVersionReference{Slug: rule.Slug, Version: rule.Version}] = rule.Author
	}
	seen := make(map[RuleCatalogReceiptKey]bool, len(receipts))
	for _, prior := range receipts {
		key := prior.RuleCatalogReceiptKey
		if key.Kind != LegacyRulePublishKind || seen[key] {
			return errors.New("invalid or duplicate legacy rule publication receipt")
		}
		if err := ValidateRuleCatalogReceipt(key, prior.Receipt); err != nil {
			return err
		}
		var ack ruleCatalogAcknowledgment
		if err := json.Unmarshal(prior.Body, &ack); err != nil {
			return err
		}
		if revisions[RuleVersionReference{Slug: key.RuleSet, Version: ack.Version}] != ack.Author {
			return errors.New("legacy rule publication receipt references a missing or inconsistent revision")
		}
		seen[key] = true
	}
	return nil
}

type Rule struct {
	RuleInput
	Version int       `json:"version"`
	Author  string    `json:"author"`
	Created time.Time `json:"created_at"`
}

type RuleVersionReference struct {
	Slug    string `json:"slug"`
	Version int    `json:"version"`
}

// RuntimeLegacyRules preserves literal rule revisions and project binding semantics.
type RuntimeLegacyRules interface {
	PublishRuntimeLegacyRule(context.Context, string, string, RuleInput) (Rule, error)
	BindRuntimeLegacyRule(context.Context, ProjectKey, string, RuleBinding) (RuleBinding, error)
	ReadRuntimeRuleReferences(context.Context, ProjectKey, string) ([]RuleVersionReference, error)
}
