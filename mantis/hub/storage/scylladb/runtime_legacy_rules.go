// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"bytes"
	"cmp"
	"context"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"mantis.local/mantis/hub/storage"
)

const (
	legacyRuleHeadFamily    = "legacy-rule-head"
	legacyRuleVersionFamily = "legacy-rule"
	legacyRuleBindingFamily = "legacy-rule-bindings"
)

type runtimeLegacyRule struct {
	Slug    string
	Version int
	Body    []byte
	Author  string
	Created time.Time
}

func legacyRuleHeadKey(slug string) string { return legacyRuleHeadFamily + "/" + slug }

func legacyRuleVersionKey(ref storage.RuleVersionReference) string {
	return legacyRuleVersionFamily + "/" + ref.Slug + "/" + strconv.Itoa(ref.Version)
}

func legacyRuleBindingsKey(project string) string { return legacyRuleBindingFamily + "/" + project }

func (row runtimeLegacyRule) matches(ref storage.RuleVersionReference) bool {
	return row.Slug == ref.Slug && row.Version == ref.Version && row.Author == runtimeOwner && !row.Created.IsZero() &&
		len(row.Body) <= 64<<10 && len(bytes.TrimSpace(row.Body)) != 0
}

func (row runtimeLegacyRule) public() storage.Rule {
	return storage.Rule{RuleInput: storage.RuleInput{Slug: row.Slug, Body: string(row.Body)}, Version: row.Version,
		Author: row.Author, Created: row.Created.UTC()}
}

func readLegacyRuleHead(ctx context.Context, view Snapshot, slug string) (int, error) {
	version, found, err := record[int](ctx, view, legacyRuleHeadKey(slug))
	if err == nil && found && version < 1 {
		return 0, ErrNodeIntegrity
	}
	return version, err
}

func readLegacyRuleVersion(ctx context.Context, view Snapshot, ref storage.RuleVersionReference) (runtimeLegacyRule, error) {
	row, found, err := record[runtimeLegacyRule](ctx, view, legacyRuleVersionKey(ref))
	if err == nil && (!found || !row.matches(ref)) {
		return runtimeLegacyRule{}, ErrNodeIntegrity
	}
	return row, err
}

// PublishRuntimeLegacyRule advances the head and stores a literal, immutable body in the same commit.
func (s *TenantStore) PublishRuntimeLegacyRule(ctx context.Context, tenant, credential string, in storage.RuleInput) (storage.Rule, error) {
	var empty storage.Rule
	if !storage.ValidRuntimeIdentifier(tenant) || !storage.ValidRuntimeIdentifier(in.Slug) ||
		len(in.Body) > 64<<10 || strings.TrimSpace(in.Body) == "" {
		return empty, runtimeFault("VALIDATION", "Supply a tenant, rule slug and a body up to 64 KiB.")
	}
	plan := func(tx *runtimeMutation, receipts runtimeKeyedReceipts[storage.RuleCatalogReceiptKey]) (storage.Rule, error) {
		if err := requireRuntimeOwner(ctx, tx.snapshot, credential); err != nil {
			return empty, err
		}
		return in.RecordPublication(ctx, receipts, func(in storage.RuleInput) (storage.Rule, error) {
			prior, err := readLegacyRuleHead(ctx, tx.snapshot, in.Slug)
			if err != nil {
				return empty, err
			}
			if prior == math.MaxInt {
				return empty, runtimeFault("CONFLICT", "The legacy rule has reached its version limit.")
			}
			ref := storage.RuleVersionReference{Slug: in.Slug, Version: prior + 1}
			row := runtimeLegacyRule{Slug: in.Slug, Version: ref.Version, Body: []byte(in.Body), Author: runtimeOwner,
				Created: tx.snapshot.observedTime()}
			if err := tx.put(legacyRuleVersionKey(ref), row); err != nil {
				return empty, err
			}
			return row.public(), tx.put(legacyRuleHeadKey(in.Slug), ref.Version)
		})
	}
	out, err := runRuntimeKeyedCommand(ctx, s, tenant, in.RequestID, ruleCatalogReceiptCoordinate, plan)
	return out, reconcileRequestMutation(in.RequestID, err, "Read the latest rule revision before retrying publication.")
}

// BindRuntimeLegacyRule selects a pinned revision or follows a project's current legacy rule head.
func (s *TenantStore) BindRuntimeLegacyRule(ctx context.Context, key storage.ProjectKey, credential string, in storage.RuleBinding) (storage.RuleBinding, error) {
	var empty storage.RuleBinding
	if !validProject(key) || !validLegacyRuleBinding(key.Project, in) {
		return empty, runtimeFault("VALIDATION", "Supply a project, rule slug and optional positive revision.")
	}
	plan := func(tx *runtimeMutation, receipts runtimeKeyedReceipts[storage.CommandKey]) (storage.RuleBinding, error) {
		if _, err := ownerProject(ctx, tx.snapshot, key, credential); err != nil {
			return empty, err
		}
		return in.Record(ctx, receipts, func(in storage.RuleBinding) (storage.RuleBinding, error) {
			head, err := readLegacyRuleHead(ctx, tx.snapshot, in.Slug)
			if err != nil {
				return empty, err
			}
			version := head
			if in.Version != nil {
				version = *in.Version
			}
			if version < 1 || version > head {
				return empty, runtimeFault("NOT_FOUND", "Rule or pinned version not found.")
			}
			if _, err := readLegacyRuleVersion(ctx, tx.snapshot, storage.RuleVersionReference{Slug: in.Slug, Version: version}); err != nil {
				return empty, err
			}
			bindings, err := readLegacyRuleBindings(ctx, tx.snapshot, key.Project)
			if err != nil {
				return empty, err
			}
			pos, found := slices.BinarySearchFunc(bindings, in, compareLegacyBindingSlugs)
			if found {
				prior := bindings[pos]
				if prior.Priority == in.Priority && equalRulePins(prior.Version, in.Version) {
					return in, nil
				}
				bindings[pos] = in
			} else {
				bindings = slices.Insert(bindings, pos, in)
			}
			return in, tx.put(legacyRuleBindingsKey(key.Project), bindings)
		})
	}
	out, err := runRuntimeKeyedCommand(ctx, s, key.Tenant, in.RequestID, credentialReceiptKey, plan)
	return out, reconcileRequestMutation(in.RequestID, err, "Read the current legacy rule binding before retrying this edit.")
}

func compareLegacyBindingSlugs(a, b storage.RuleBinding) int { return cmp.Compare(a.Slug, b.Slug) }

func validLegacyRuleBinding(project string, entry storage.RuleBinding) bool {
	return entry.Project == project && storage.ValidRuntimeIdentifier(entry.Slug) &&
		(entry.Version == nil || *entry.Version > 0)
}

func validLegacyRuleBindings(project string, bindings []storage.RuleBinding) bool {
	if len(bindings) == 0 {
		return false
	}
	for i, entry := range bindings {
		if entry.RequestID != "" || !validLegacyRuleBinding(project, entry) || (i > 0 && compareLegacyBindingSlugs(bindings[i-1], entry) >= 0) {
			return false
		}
	}
	return true
}

func readLegacyRuleBindings(ctx context.Context, view Snapshot, project string) ([]storage.RuleBinding, error) {
	bindings, found, err := record[[]storage.RuleBinding](ctx, view, legacyRuleBindingsKey(project))
	if err == nil && found && !validLegacyRuleBindings(project, bindings) {
		return nil, ErrNodeIntegrity
	}
	return bindings, err
}

func readLegacyRuleReferences(ctx context.Context, view Snapshot, project string) ([]storage.RuleVersionReference, error) {
	bindings, err := readLegacyRuleBindings(ctx, view, project)
	if err != nil || len(bindings) == 0 {
		return nil, err
	}
	slices.SortFunc(bindings, func(a, b storage.RuleBinding) int {
		return cmp.Or(cmp.Compare(a.Priority, b.Priority), compareLegacyBindingSlugs(a, b))
	})
	keys := make([]string, 0, len(bindings))
	for _, binding := range bindings {
		keys = append(keys, legacyRuleHeadKey(binding.Slug))
	}
	if err := view.prefetchKeys(ctx, keys); err != nil {
		return nil, err
	}
	refs := make([]storage.RuleVersionReference, 0, len(bindings))
	for _, binding := range bindings {
		head, err := readLegacyRuleHead(ctx, view, binding.Slug)
		if err != nil {
			return nil, err
		}
		version := head
		if binding.Version != nil {
			version = *binding.Version
		}
		if version < 1 || version > head {
			return nil, ErrNodeIntegrity
		}
		refs = append(refs, storage.RuleVersionReference{Slug: binding.Slug, Version: version})
	}
	return refs, nil
}

func readRuntimeLegacyRules(ctx context.Context, view Snapshot, project string) ([]storage.Rule, error) {
	refs, err := readLegacyRuleReferences(ctx, view, project)
	if err != nil || len(refs) == 0 {
		return nil, err
	}
	keys := make([]string, 0, len(refs))
	for _, ref := range refs {
		keys = append(keys, legacyRuleVersionKey(ref))
	}
	if err := view.prefetchKeys(ctx, keys); err != nil {
		return nil, err
	}
	out := make([]storage.Rule, 0, len(refs))
	for _, ref := range refs {
		row, err := readLegacyRuleVersion(ctx, view, ref)
		if err != nil {
			return nil, err
		}
		out = append(out, row.public())
	}
	return out, nil
}

// ReadRuntimeRuleReferences combines the effective legacy and modern versions without loading bodies.
func (s *TenantStore) ReadRuntimeRuleReferences(ctx context.Context, key storage.ProjectKey, credential string) (
	_ []storage.RuleVersionReference, resultErr error,
) {
	if !validProject(key) {
		return nil, runtimeFault("VALIDATION", "Supply a valid project.")
	}
	view, err := s.OpenSnapshot(ctx, key.Tenant)
	if err != nil {
		return nil, err
	}
	defer view.finishSnapshotRead(ctx, &resultErr)
	scope := storage.RuleSetScope{Project: key.Project}
	if _, err := authorizeRuntimeRuleScope(ctx, view, key.Tenant, credential, scope); err != nil {
		return nil, err
	}
	refs, err := readLegacyRuleReferences(ctx, view, key.Project)
	if err != nil {
		return nil, err
	}
	modern, err := scopedRuntimeRuleSelections(ctx, view, scope, "")
	if err != nil {
		return nil, err
	}
	for _, rule := range modern {
		refs = append(refs, storage.RuleVersionReference{Slug: rule.RuleSet, Version: rule.Release})
	}
	return refs, nil
}
