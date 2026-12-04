// SPDX-License-Identifier: GPL-3.0-only
package storage

import (
	"context"
	"time"
)

type RuleInput struct {
	Slug string `json:"slug"`
	Body string `json:"body"`
}

type RuleBinding struct {
	Project  string `json:"project"`
	Slug     string `json:"slug"`
	Version  *int   `json:"version,omitempty"`
	Priority int    `json:"priority,omitempty"`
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
