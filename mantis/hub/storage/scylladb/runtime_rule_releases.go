// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"errors"
	"math"
	"slices"
	"strconv"
	"unicode/utf8"

	"mantis.local/mantis/hub/storage"
)

func (s *TenantStore) ReleaseRuntimeRuleSet(ctx context.Context, tenant, credential string, in storage.RuleSetReleaseInput,
	defaults, fingerprint string) (storage.RuleSetRelease, error) {
	var empty storage.RuleSetRelease
	if !storage.ValidRuntimeIdentifier(tenant) || !storage.ValidRuntimeIdentifier(in.RuleSet) || !storage.ValidRuntimeIdentifier(in.RequestID) ||
		in.ExpectedRelease == nil || *in.ExpectedRelease < 0 || *in.ExpectedRelease == math.MaxInt ||
		(in.ExpectedDraft != "" && !storage.ValidSHA256(in.ExpectedDraft)) || !storage.ValidSHA256(fingerprint) ||
		len(in.Notes) > 4096 || !utf8.ValidString(in.Notes) {
		return empty, runtimeFault("VALIDATION", "Supply a rule set, expected release, stable request ID and valid release notes.")
	}
	if _, err := decodeRuntimeRuleDefaults(defaults); err != nil {
		return empty, err
	}
	out, err := runRuntimeMutation(ctx, s, tenant, func(tx *runtimeMutation) (storage.RuleSetRelease, error) {
		if err := requireRuntimeOwner(ctx, tx.snapshot, credential); err != nil {
			return empty, err
		}
		set, err := loadRuntimeRuleSet(ctx, tx.snapshot, in.RuleSet)
		if err != nil {
			return empty, err
		}
		receiptKey := runtimeRuleReleaseReceiptKey(in.RuleSet, in.RequestID)
		if replay, found, err := findRuntimeRuleReleaseReceipt(ctx, tx.snapshot, set, in.RequestID, fingerprint); found || err != nil {
			return replay, err
		}
		if set.LatestRelease != *in.ExpectedRelease {
			return empty, runtimeFault("VERSION_CONFLICT", "The latest release changed. Read it before publishing.")
		}
		if len(set.Drafts) == 0 {
			return empty, runtimeFault("CONFLICT", "Add a draft file before releasing this rule set.")
		}
		files, err := readRuntimeRuleFiles(ctx, tx.snapshot, in.RuleSet, set.Drafts)
		if err != nil {
			return empty, err
		}
		if in.ExpectedDraft != "" {
			digest, err := storage.RuleDraftDigest(files)
			if err != nil {
				return empty, err
			}
			if digest != in.ExpectedDraft {
				return empty, runtimeFault("VERSION_CONFLICT", "The draft changed. Review it again before publishing.")
			}
		}
		chosen := defaults
		if in.DefaultVars == nil {
			chosen, err = currentRuntimeRuleDefaults(ctx, tx.snapshot, set)
			if err != nil {
				return empty, err
			}
		}
		set.LatestRelease++
		release := storage.RuleSetRelease{RuleSet: in.RuleSet, Release: set.LatestRelease, Notes: in.Notes,
			Author: runtimeOwner, CreatedAt: tx.snapshot.observedTime()}
		published := runtimeRuleRelease{RuleSetRelease: release, Defaults: chosen,
			RequestID: in.RequestID, Fingerprint: fingerprint, Files: set.Drafts}
		if err := tx.put(runtimeRuleReleaseKey(in.RuleSet, set.LatestRelease), published); err != nil {
			return empty, err
		}
		if err := tx.put(receiptKey, runtimeRuleReleaseReceipt{Release: set.LatestRelease, Fingerprint: fingerprint}); err != nil {
			return empty, err
		}
		if err := tx.put(runtimeRuleSetKey(in.RuleSet), set); err != nil {
			return empty, err
		}
		return release, tx.publishRuntimeRuleEvents(ctx, set, release)
	})
	if errors.Is(err, ErrCommitUnknown) {
		return s.reconcileRuntimeRuleRelease(ctx, tenant, credential, in, fingerprint)
	}
	return out, err
}

func (s *TenantStore) reconcileRuntimeRuleRelease(ctx context.Context, tenant, credential string,
	in storage.RuleSetReleaseInput, fingerprint string) (_ storage.RuleSetRelease, resultErr error) {
	var empty storage.RuleSetRelease
	unknown := runtimeFault("COMMIT_UNKNOWN", "Replay the original rule publication request to reconcile the result.")
	snap, err := s.OpenSnapshot(ctx, tenant)
	if err != nil {
		return empty, unknown
	}
	defer snap.finishSnapshotRead(ctx, &resultErr)
	if err := requireRuntimeOwner(ctx, snap, credential); err != nil {
		return empty, unknown
	}
	set, err := loadRuntimeRuleSet(ctx, snap, in.RuleSet)
	if err != nil {
		return empty, unknown
	}
	result, found, err := findRuntimeRuleReleaseReceipt(ctx, snap, set, in.RequestID, fingerprint)
	if err == nil && found {
		return result, nil
	}
	var fault *storage.TaskClaimError
	if errors.As(err, &fault) && fault.Code == "CONFLICT" {
		return empty, err
	}
	return empty, unknown
}

func loadRuntimeRuleRelease(ctx context.Context, snap Snapshot, set runtimeRuleSet, version int) (runtimeRuleRelease, error) {
	if version < 1 || version > set.LatestRelease {
		return runtimeRuleRelease{}, runtimeFault("NOT_FOUND", "Rule set release not found.")
	}
	row, found, err := record[runtimeRuleRelease](ctx, snap, runtimeRuleReleaseKey(set.Slug, version))
	if err != nil {
		return row, err
	}
	if !found || !validRuntimeRuleRelease(set.Slug, version, row) {
		return runtimeRuleRelease{}, ErrNodeIntegrity
	}
	return row, nil
}

func validRuntimeRuleRelease(slug string, version int, row runtimeRuleRelease) bool {
	return row.RuleSet == slug && row.Release == version && row.Author == runtimeOwner &&
		!row.CreatedAt.IsZero() && storage.ValidRuntimeIdentifier(row.RequestID) && storage.ValidSHA256(row.Fingerprint) &&
		len(row.Files) > 0 && validRuntimeRuleRefs(row.Files)
}

func findRuntimeRuleReleaseReceipt(ctx context.Context, snap Snapshot, set runtimeRuleSet, requestID, fingerprint string) (storage.RuleSetRelease, bool, error) {
	receipt, found, err := record[runtimeRuleReleaseReceipt](ctx, snap, runtimeRuleReleaseReceiptKey(set.Slug, requestID))
	if err != nil || !found {
		return storage.RuleSetRelease{}, found, err
	}
	row, err := loadRuntimeRuleRelease(ctx, snap, set, receipt.Release)
	if err != nil {
		return storage.RuleSetRelease{}, true, err
	}
	if row.RequestID != requestID || row.Fingerprint != receipt.Fingerprint {
		return storage.RuleSetRelease{}, true, ErrNodeIntegrity
	}
	if receipt.Fingerprint != fingerprint {
		return storage.RuleSetRelease{}, true, runtimeFault("CONFLICT", "This request ID was already used with different release parameters.")
	}
	return row.RuleSetRelease, true, nil
}

func currentRuntimeRuleDefaults(ctx context.Context, snap Snapshot, set runtimeRuleSet) (string, error) {
	if set.LatestRelease == 0 {
		return set.Defaults, nil
	}
	row, err := loadRuntimeRuleRelease(ctx, snap, set, set.LatestRelease)
	return row.Defaults, err
}

func (tx *runtimeMutation) publishRuntimeRuleEvents(ctx context.Context, set runtimeRuleSet, release storage.RuleSetRelease) error {
	ids, err := readProjectDirectory(ctx, tx.snapshot)
	if err != nil {
		return err
	}
	for _, id := range ids {
		bindings, err := readRuntimeRuleBindings(ctx, tx.snapshot, id)
		if err != nil {
			return err
		}
		if !followsRuntimeRuleRelease(bindings, set) {
			continue
		}
		project, err := projectRecord(ctx, tx.snapshot, id)
		if err != nil {
			return err
		}
		if err := tx.event(&project, storage.RuntimeProjectEvent{Actor: runtimeOwner, Kind: "rule.released",
			Status: set.Slug + "@" + strconv.Itoa(release.Release), At: release.CreatedAt}); err != nil {
			return err
		}
		if err := tx.put("project/"+id, project); err != nil {
			return err
		}
	}
	return nil
}

func (s *TenantStore) ReadRuntimeRuleSet(ctx context.Context, tenant, credential string,
	in storage.RuleSetQuery) (_ storage.RuleSetDetails, resultErr error) {
	var out storage.RuleSetDetails
	if !storage.ValidRuntimeIdentifier(tenant) || !storage.ValidRuntimeIdentifier(in.RuleSet) || in.Release < 0 ||
		(in.Draft && in.Release != 0) || !validRuntimeRuleScope(in.RuleSetScope) {
		return out, runtimeFault("VALIDATION", "Supply a valid rule scope and either a release or a draft.")
	}
	snap, err := s.OpenSnapshot(ctx, tenant)
	if err != nil {
		return out, err
	}
	defer snap.finishSnapshotRead(ctx, &resultErr)
	actor, scope, err := authorizeRuntimeRuleQuery(ctx, snap, tenant, credential, in)
	if err != nil {
		return out, err
	}
	selected, err := scopedRuntimeRuleSelections(ctx, snap, scope, in.RuleSet)
	if err != nil {
		return out, err
	}
	if len(selected) == 0 {
		return out, runtimeFault("NOT_FOUND", "Rule set not found in the requested scope.")
	}
	out.RuleSetSelection = selected[len(selected)-1].RuleSetSelection
	if !in.Draft && (out.Release == 0 || in.Release > out.Release) {
		return out, runtimeFault("NOT_FOUND", "Rule set release not found in the requested scope.")
	}
	if in.Release != 0 {
		out.Release = in.Release
	}
	set, err := loadRuntimeRuleSet(ctx, snap, in.RuleSet)
	if err != nil {
		return out, err
	}
	defaults, refs := set.Defaults, set.Drafts
	if out.Release > 0 {
		release, err := loadRuntimeRuleRelease(ctx, snap, set, out.Release)
		if err != nil {
			return out, err
		}
		defaults = release.Defaults
		if !in.Draft {
			refs = release.Files
		}
	}
	if !actor.Owner && !in.Draft {
		refs = slices.DeleteFunc(slices.Clone(refs), func(ref runtimeRuleFileRef) bool { return ref.Selector != "[]" })
	}
	out.DefaultVars, err = decodeRuntimeRuleDefaults(defaults)
	if err != nil {
		return out, ErrNodeIntegrity
	}
	out.Files, err = readRuntimeRuleFiles(ctx, snap, set.Slug, refs)
	if err != nil {
		return out, err
	}
	out.Draft = in.Draft
	if in.Draft {
		out.DraftDigest, err = storage.RuleDraftDigest(out.Files)
	}
	return out, err
}

func authorizeRuntimeRuleQuery(ctx context.Context, snap Snapshot, tenant, credential string, in storage.RuleSetQuery) (
	storage.RuntimeActor, storage.RuleSetScope, error,
) {
	if !in.Draft {
		actor, err := authorizeRuntimeRuleScope(ctx, snap, tenant, credential, in.RuleSetScope)
		return actor, in.RuleSetScope, err
	}
	access, err := authorizeRuntimeRuleEdit(ctx, snap, in.Project, credential, storage.RuleSetResource, in.RuleSet, storage.EditRuleDraft)
	if err != nil {
		return access.actor, in.RuleSetScope, err
	}
	if access.actor.Owner {
		actor, err := authorizeRuntimeRuleScope(ctx, snap, tenant, credential, in.RuleSetScope)
		return actor, in.RuleSetScope, err
	}
	key := storage.ProjectKey{Tenant: tenant, Project: access.actor.Project}
	err = requireRuleOverrideRepository(ctx, snap, key, in.RepositoryID)
	return access.actor, storage.RuleSetScope{}, err
}

func (s *TenantStore) ListRuntimeRuleSets(ctx context.Context, tenant, credential string,
	scope storage.RuleSetScope) (_ []storage.RuleSetSelection, resultErr error) {
	if !storage.ValidRuntimeIdentifier(tenant) || !validRuntimeRuleScope(scope) {
		return nil, runtimeFault("VALIDATION", "Supply a valid rule set scope.")
	}
	snap, err := s.OpenSnapshot(ctx, tenant)
	if err != nil {
		return nil, err
	}
	defer snap.finishSnapshotRead(ctx, &resultErr)
	if _, err := authorizeRuntimeRuleScope(ctx, snap, tenant, credential, scope); err != nil {
		return nil, err
	}
	selected, err := scopedRuntimeRuleSelections(ctx, snap, scope, "")
	if err != nil {
		return nil, err
	}
	return publicRuntimeRuleSelections(selected), nil
}
