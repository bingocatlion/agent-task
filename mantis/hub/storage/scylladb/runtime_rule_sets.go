// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"math"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/repoidentity"
)

const ruleSetDirectoryKey = "rule-set-directory"

var _ storage.RuntimeRulePublishing = (*TenantStore)(nil)

type runtimeRuleSet struct {
	storage.RuleSet
	Defaults string
	Drafts   []runtimeRuleFileRef
}

type runtimeRuleFileRef struct {
	Path, Target, Selector string
	Version                int
}

type runtimeRuleRelease struct {
	storage.RuleSetRelease
	Defaults, RequestID, Fingerprint string
	Files                            []runtimeRuleFileRef
}

type runtimeRuleReleaseReceipt struct {
	Release     int
	Fingerprint string
}

func runtimeRuleSetKey(slug string) string { return "rule-set/" + slug }

func runtimeRuleVersionKey(slug string, ref runtimeRuleFileRef) string {
	return "rule-file/" + slug + "/" + contentRef([]byte(ref.Path+"\x00"+ref.Target+"\x00"+ref.Selector)) + "/" + strconv.Itoa(ref.Version)
}

func runtimeRuleReleaseKey(slug string, release int) string {
	return "rule-release/" + slug + "/" + strconv.Itoa(release)
}

func runtimeRuleReleaseReceiptKey(slug, request string) string {
	return "rule-release-receipt/" + slug + "/" + request
}

func readRuntimeRuleDirectory(ctx context.Context, snap Snapshot) ([]string, error) {
	slugs, _, err := record[[]string](ctx, snap, ruleSetDirectoryKey)
	if err != nil {
		return nil, err
	}
	for i, slug := range slugs {
		if !storage.ValidRuntimeIdentifier(slug) || (i != 0 && slugs[i-1] >= slug) {
			return nil, ErrNodeIntegrity
		}
	}
	return slugs, nil
}

func loadRuntimeRuleSet(ctx context.Context, snap Snapshot, slug string) (runtimeRuleSet, error) {
	set, found, err := record[runtimeRuleSet](ctx, snap, runtimeRuleSetKey(slug))
	if err != nil {
		return set, err
	}
	if !found {
		return set, runtimeFault("NOT_FOUND", "Rule set not found.")
	}
	if !validRuntimeRuleSet(slug, set) {
		return runtimeRuleSet{}, ErrNodeIntegrity
	}
	return set, nil
}

func validRuntimeRuleSet(slug string, set runtimeRuleSet) bool {
	return set.Slug == slug && set.LatestRelease >= 0 && validRuntimeRuleName(set.Name) &&
		set.Author == runtimeOwner && !set.CreatedAt.IsZero() && validRuntimeRuleRefs(set.Drafts)
}

func validRuntimeRuleName(name string) bool {
	return strings.TrimSpace(name) == name && name != "" && len(name) <= 256 && utf8.ValidString(name)
}

func decodeRuntimeRuleDefaults(raw string) (map[string]any, error) {
	var out map[string]any
	if len(raw) > 32<<10 || json.Unmarshal([]byte(raw), &out) != nil || out == nil {
		return nil, runtimeFault("VALIDATION", "Supply a rule defaults object up to 32 KiB.")
	}
	return out, nil
}

func (s *TenantStore) CreateRuntimeRuleSet(ctx context.Context, tenant, credential string, in storage.RuleSetInput, defaults string) (storage.RuleSet, error) {
	if !storage.ValidRuntimeIdentifier(tenant) || !storage.ValidRuntimeIdentifier(in.Slug) || !validRuntimeRuleName(in.Name) {
		return storage.RuleSet{}, runtimeFault("VALIDATION", "Supply a valid rule set slug and display name.")
	}
	values, err := decodeRuntimeRuleDefaults(defaults)
	if err != nil {
		return storage.RuleSet{}, err
	}
	if in.RequestID != "" {
		in.DefaultVars = values
	}
	plan := func(tx *runtimeMutation, receipts runtimeKeyedReceipts[storage.RuleCatalogReceiptKey]) (storage.RuleSet, error) {
		if err := requireRuntimeOwner(ctx, tx.snapshot, credential); err != nil {
			return storage.RuleSet{}, err
		}
		return in.RecordCreation(ctx, receipts, defaults, func(in storage.RuleSetInput) (storage.RuleSet, error) {
			slugs, err := readRuntimeRuleDirectory(ctx, tx.snapshot)
			if err != nil {
				return storage.RuleSet{}, err
			}
			position, exists := slices.BinarySearch(slugs, in.Slug)
			if exists {
				return storage.RuleSet{}, runtimeFault("CONFLICT", "This rule set already exists.")
			}
			out := storage.RuleSet{RuleSetInput: in, Author: runtimeOwner, CreatedAt: tx.snapshot.observedTime()}
			out.DefaultVars = nil
			if err := tx.put(runtimeRuleSetKey(in.Slug), runtimeRuleSet{RuleSet: out, Defaults: defaults}); err != nil {
				return storage.RuleSet{}, err
			}
			out.DefaultVars = values
			return out, tx.put(ruleSetDirectoryKey, slices.Insert(slugs, position, in.Slug))
		})
	}
	out, err := runRuntimeKeyedCommand(ctx, s, tenant, in.RequestID, ruleCatalogReceiptCoordinate, plan)
	return out, reconcileRequestMutation(in.RequestID, err, "Read the rule set before retrying creation.")
}

func compareRuntimeRuleRefs(a, b runtimeRuleFileRef) int {
	return cmp.Or(strings.Compare(a.Path, b.Path), strings.Compare(a.Target, b.Target), strings.Compare(a.Selector, b.Selector))
}

func encodeRuntimeRuleSelector(labels []string) string {
	if len(labels) == 0 {
		return "[]"
	}
	raw, _ := json.Marshal(labels)
	return string(raw)
}

func validRuntimeRuleRefs(refs []runtimeRuleFileRef) bool {
	for i, ref := range refs {
		if ref.Version < 1 || ref.Path == "." || !repoidentity.OpenSpecRoot(ref.Path) || ref.Target == "" || ref.Selector == "" ||
			(i > 0 && compareRuntimeRuleRefs(refs[i-1], ref) >= 0) {
			return false
		}
	}
	return true
}

func (s *TenantStore) WriteRuntimeRuleFile(ctx context.Context, tenant, credential string, in storage.RuleFileInput, selector string, template bool) (storage.RuleFileVersion, error) {
	if !storage.ValidRuntimeIdentifier(tenant) || !storage.ValidRuntimeIdentifier(in.RuleSet) || in.LogicalPath == "." ||
		!repoidentity.OpenSpecRoot(in.LogicalPath) || in.Target == "" || (in.MergeMode != "append" && in.MergeMode != "replace") ||
		in.ExpectedVersion == nil || *in.ExpectedVersion < 0 || *in.ExpectedVersion == math.MaxInt ||
		strings.TrimSpace(in.Body) == "" || len(in.Body) > 64<<10 || !utf8.ValidString(in.Body) ||
		selector != encodeRuntimeRuleSelector(in.AppliesToLabels) {
		return storage.RuleFileVersion{}, runtimeFault("VALIDATION", "Supply a rule draft, selector and expected version.")
	}
	ref := runtimeRuleFileRef{Path: in.LogicalPath, Target: in.Target, Selector: selector, Version: *in.ExpectedVersion + 1}
	plan := func(tx *runtimeMutation, receipts runtimeKeyedReceipts[storage.RuleCatalogReceiptKey]) (storage.RuleFileVersion, error) {
		access, err := authorizeRuntimeRuleEdit(ctx, tx.snapshot, "", credential, storage.RuleSetResource, in.RuleSet, storage.EditRuleDraft)
		if err != nil {
			return storage.RuleFileVersion{}, err
		}
		tx.deadline = access.expires
		return in.RecordDraft(ctx, receipts, access.actor, contentRef([]byte(credential)), selector, template, func() (storage.RuleFileVersion, error) {
			set, err := loadRuntimeRuleSet(ctx, tx.snapshot, in.RuleSet)
			if err != nil {
				return storage.RuleFileVersion{}, err
			}
			at, found := slices.BinarySearchFunc(set.Drafts, ref, compareRuntimeRuleRefs)
			current := 0
			if found {
				current = set.Drafts[at].Version
			}
			if current != *in.ExpectedVersion {
				return storage.RuleFileVersion{}, runtimeFault("VERSION_CONFLICT", "The draft changed. Read its current version before editing it.")
			}
			out := storage.RuleFileVersion{RuleDelivery: in.RuleDelivery, RuleSet: in.RuleSet, LogicalPath: in.LogicalPath,
				Target: in.Target, MergeMode: in.MergeMode, Body: in.Body, Version: ref.Version, Author: access.actor.ID,
				CreatedAt: tx.snapshot.observedTime(), AppliesToLabels: in.AppliesToLabels, Template: template}
			if err := tx.put(runtimeRuleVersionKey(in.RuleSet, ref), out); err != nil {
				return storage.RuleFileVersion{}, err
			}
			if found {
				set.Drafts[at] = ref
			} else {
				set.Drafts = slices.Insert(set.Drafts, at, ref)
			}
			if err := tx.put(runtimeRuleSetKey(in.RuleSet), set); err != nil || access.actor.Owner {
				return out, err
			}
			project, err := projectRecord(ctx, tx.snapshot, access.actor.Project)
			if err != nil {
				return storage.RuleFileVersion{}, err
			}
			if err := tx.event(&project, storage.RuntimeProjectEvent{Actor: access.actor.ID, Kind: "rule.draft_changed",
				Status: in.RuleSet, At: out.CreatedAt}); err != nil {
				return storage.RuleFileVersion{}, err
			}
			return out, tx.put("project/"+project.ID, project)
		})
	}
	out, err := runRuntimeKeyedCommand(ctx, s, tenant, in.RequestID, ruleCatalogReceiptCoordinate, plan)
	return out, reconcileRequestMutation(in.RequestID, err, "Read the current draft before retrying this edit.")
}

func readRuntimeRuleFiles(ctx context.Context, snap Snapshot, slug string, refs []runtimeRuleFileRef) ([]storage.RuleFileVersion, error) {
	files := make([]storage.RuleFileVersion, 0, len(refs))
	keys := make([]string, 0, len(refs))
	for _, ref := range refs {
		keys = append(keys, runtimeRuleVersionKey(slug, ref))
	}
	if err := snap.prefetchKeys(ctx, keys); err != nil {
		return nil, err
	}
	for i, ref := range refs {
		file, found, err := record[storage.RuleFileVersion](ctx, snap, keys[i])
		if err != nil {
			return nil, err
		}
		if !found || !matchesRuntimeRuleFile(slug, ref, file) {
			return nil, ErrNodeIntegrity
		}
		files = append(files, file)
	}
	return files, nil
}

func matchesRuntimeRuleFile(slug string, ref runtimeRuleFileRef, file storage.RuleFileVersion) bool {
	return file.RuleSet == slug && file.LogicalPath == ref.Path && file.Target == ref.Target && file.Version == ref.Version &&
		encodeRuntimeRuleSelector(file.AppliesToLabels) == ref.Selector && storage.ValidRuntimeIdentifier(file.Author) && !file.CreatedAt.IsZero()
}

func reconcileRuleMutation(err error, message string) error {
	if errors.Is(err, ErrCommitUnknown) {
		return runtimeFault("COMMIT_UNKNOWN", message)
	}
	return err
}

func reconcileRequestMutation(requestID string, err error, message string) error {
	if requestID != "" {
		message = "Replay the original request with the same identifier and parameters to reconcile the result."
	}
	return reconcileRuleMutation(err, message)
}
