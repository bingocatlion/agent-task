// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/sqlite"
	"mantis.local/mantis/repoidentity"
)

type RuleSetInput = storage.RuleSetInput
type RuleSet = storage.RuleSet
type RuleFileInput = storage.RuleFileInput
type RuleFileVersion = storage.RuleFileVersion
type RuleSetReleaseInput = storage.RuleSetReleaseInput
type RuleSetRelease = storage.RuleSetRelease
type RuleSetBinding = storage.RuleSetBinding
type RuleSetBindingExpectation = storage.RuleSetBindingExpectation

func (s *Store) CreateRuleSet(ctx context.Context, actor Actor, in RuleSetInput) (RuleSet, error) {
	if err := ownerOnly(actor); err != nil {
		return RuleSet{}, err
	}
	defaults, err := prepareRuleSet(&in)
	if err != nil {
		return RuleSet{}, err
	}
	return runKeyedRuleCatalogCommand(ctx, s.db, in.RequestID, func(tx *sql.Tx, receipts storage.RuleCatalogReceiptWriter) (RuleSet, error) {
		return in.RecordCreation(ctx, receipts, defaults, func(input RuleSetInput) (RuleSet, error) {
			out := RuleSet{RuleSetInput: input, Author: actor.ID, CreatedAt: s.now().UTC().Truncate(time.Millisecond)}
			err := sqlite.InsertRuleSet(ctx, tx, out, defaults)
			if errors.Is(err, sql.ErrNoRows) {
				return RuleSet{}, fault("CONFLICT", "This rule set already exists.")
			}
			return out, err
		})
	})
}

func prepareRuleSet(in *RuleSetInput) (string, error) {
	if err := validateOptionalCommandRequestID(in.RequestID); err != nil {
		return "", err
	}
	in.Name = strings.TrimSpace(in.Name)
	if !validID(in.Slug) || in.Name == "" || len(in.Name) > 256 || !utf8.ValidString(in.Name) {
		return "", fault("VALIDATION", "Supply a rule set slug and display name.")
	}
	return encodeRuleVariables(in.DefaultVars)
}

func normalizeRuleBlock(target, mode *string, path, body string, version *int, allowRemoval bool) error {
	if *target == "" {
		*target = "all"
	}
	if *mode == "" {
		*mode = "append"
	}
	remove := allowRemoval && *mode == "remove"
	if path == "." || !repoidentity.OpenSpecRoot(path) ||
		(*target != "all" && !validSessionRuleTarget(*target)) ||
		(*mode != "append" && *mode != "replace" && !remove) ||
		version == nil || *version < 0 || (remove && body != "") ||
		(!remove && strings.TrimSpace(body) == "") || len(body) > 64*1024 || !utf8.ValidString(body) {
		return fault("VALIDATION", "Supply a logical path, supported target and merge mode, expected version, and a UTF-8 body up to 64 KiB for a non-removal rule.")
	}
	return nil
}

func (s *Store) PutRuleFile(ctx context.Context, actor Actor, in RuleFileInput) (RuleFileVersion, error) {
	labels, delivery, err := normalizeRuleFile(&in)
	if err != nil {
		return RuleFileVersion{}, err
	}
	return runKeyedRuleCatalogCommand(ctx, s.db, in.RequestID, func(tx *sql.Tx, receipts storage.RuleCatalogReceiptWriter) (RuleFileVersion, error) {
		if err := s.authorizeRuleGrant(ctx, tx, actor, actor.Project, ruleSetResource, in.RuleSet, editRuleDraft); err != nil {
			return RuleFileVersion{}, err
		}
		if _, err := latestRuleSetRelease(ctx, tx, in.RuleSet); err != nil {
			return RuleFileVersion{}, err
		}
		template, err := ruleTemplateEnabled(in.Body, in.Template)
		if err != nil {
			return RuleFileVersion{}, err
		}
		principal := storage.RuntimeActor{ID: actor.ID, Project: actor.Project, Owner: actor.Owner}
		return in.RecordDraft(ctx, receipts, principal, actor.credentialHash, labels, template, func() (RuleFileVersion, error) {
			version, err := sqlite.ReadRuleDraftVersion(ctx, tx, in.RuleSet, in.LogicalPath, in.Target, labels)
			if err != nil {
				return RuleFileVersion{}, err
			}
			if version != *in.ExpectedVersion {
				return RuleFileVersion{}, fault("VERSION_CONFLICT", "The draft changed. Read its current version before editing it.")
			}
			out := RuleFileVersion{RuleSet: in.RuleSet, LogicalPath: in.LogicalPath, Target: in.Target, Version: version + 1,
				MergeMode: in.MergeMode, Body: in.Body, Author: actor.ID, CreatedAt: s.now().UTC().Truncate(time.Millisecond),
				AppliesToLabels: in.AppliesToLabels, Template: template, RuleDelivery: in.RuleDelivery}
			err = sqlite.InsertRuleFileVersion(ctx, tx, out, labels, delivery)
			if err != nil || actor.Owner {
				return out, err
			}
			return out, event(ctx, tx, actor.Project, "", actor.ID, "rule.draft_changed", in.RuleSet, out.CreatedAt.UnixMilli())
		})
	})
}

func normalizeRuleFile(in *RuleFileInput) (string, string, error) {
	if err := validateOptionalCommandRequestID(in.RequestID); err != nil {
		return "", "", err
	}
	if !validID(in.RuleSet) {
		return "", "", fault("VALIDATION", "A valid rule set slug is required.")
	}
	if err := normalizeRuleBlock(&in.Target, &in.MergeMode, in.LogicalPath, in.Body, in.ExpectedVersion, false); err != nil {
		return "", "", err
	}
	delivery, err := normalizeRuleDelivery(&in.RuleDelivery, in.Target, in.MergeMode)
	if err != nil {
		return "", "", err
	}
	if !validTaskLabels(in.AppliesToLabels) {
		return "", "", fault("VALIDATION", "Use valid task labels for the rule selector.")
	}
	in.AppliesToLabels = normalizeTaskLabels(in.AppliesToLabels)
	labels, err := json.Marshal(in.AppliesToLabels)
	if err != nil {
		return "", "", err
	}
	return string(labels), delivery, nil
}

func latestRuleSetRelease(ctx context.Context, tx *sql.Tx, slug string) (int, error) {
	release, err := sqlite.LatestRuleSetRelease(ctx, tx, slug)
	if errors.Is(err, sql.ErrNoRows) {
		err = fault("NOT_FOUND", "Rule set not found.")
	}
	return release, err
}

func (s *Store) ReleaseRuleSet(ctx context.Context, actor Actor, in RuleSetReleaseInput) (RuleSetRelease, error) {
	if err := ownerOnly(actor); err != nil {
		return RuleSetRelease{}, err
	}
	defaults, fingerprint, err := prepareRuleRelease(in)
	if err != nil {
		return RuleSetRelease{}, err
	}
	saved, priorFingerprint, err := sqlite.ReadRuleReleaseReceipt(ctx, s.db, in.RuleSet, in.RequestID)
	if err == nil {
		return matchRuleRelease(saved, priorFingerprint, fingerprint)
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return RuleSetRelease{}, err
	}
	result, err := commandTx(ctx, s.db, in.RequestID, func(tx *sql.Tx) (RuleSetRelease, error) {
		// Another Hub can release this request between the read and the write transaction.
		out, priorFingerprint, err := sqlite.ReadRuleReleaseReceipt(ctx, tx, in.RuleSet, in.RequestID)
		if err == nil {
			return matchRuleRelease(out, priorFingerprint, fingerprint)
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return RuleSetRelease{}, err
		}
		current, err := latestRuleSetRelease(ctx, tx, in.RuleSet)
		if err != nil {
			return RuleSetRelease{}, err
		}
		if current != *in.ExpectedRelease {
			return RuleSetRelease{}, fault("VERSION_CONFLICT", "The latest release changed. Read it before publishing.")
		}
		if err := verifyExpectedRuleDraft(ctx, tx, in.RuleSet, in.ExpectedDraft); err != nil {
			return RuleSetRelease{}, err
		}
		selectedDefaults := defaults
		if in.DefaultVars == nil {
			selectedDefaults, err = sqlite.ReadRuleReleaseDefaults(ctx, tx, in.RuleSet, current)
			if err != nil {
				return RuleSetRelease{}, err
			}
		}
		out = RuleSetRelease{RuleSet: in.RuleSet, Release: current + 1, Notes: in.Notes,
			Author: actor.ID, CreatedAt: s.now().UTC().Truncate(time.Millisecond)}
		hasFiles, err := sqlite.FreezeRuleSet(ctx, tx, out, in.RequestID, fingerprint, selectedDefaults)
		if err != nil {
			return RuleSetRelease{}, err
		}
		if !hasFiles {
			return RuleSetRelease{}, fault("CONFLICT", "Add a draft file before releasing this rule set.")
		}
		return out, sqlite.RecordRuleSetRelease(ctx, tx, out)
	})
	return recoverSQLiteCommandReceipt(ctx, s.db, in.RequestID, result, err, func(tx *sql.Tx, _ error) (RuleSetRelease, error) {
		out, priorFingerprint, err := sqlite.ReadRuleReleaseReceipt(ctx, tx, in.RuleSet, in.RequestID)
		if err != nil {
			return out, err
		}
		return matchRuleRelease(out, priorFingerprint, fingerprint)
	})
}

func matchRuleRelease(release RuleSetRelease, stored, requested string) (RuleSetRelease, error) {
	if stored != requested {
		return RuleSetRelease{}, fault("CONFLICT", "This request ID was already used with different release parameters.")
	}
	return release, nil
}

func prepareRuleRelease(in RuleSetReleaseInput) (string, string, error) {
	if !validID(in.RuleSet) || !validID(in.RequestID) || in.ExpectedRelease == nil ||
		*in.ExpectedRelease < 0 || len(in.Notes) > 4096 || !utf8.ValidString(in.Notes) ||
		(in.ExpectedDraft != "" && !canonicalSnapshotDigest(in.ExpectedDraft)) {
		return "", "", fault("VALIDATION", "Supply the rule set, expected release, stable request ID and optional release notes.")
	}
	fingerprint := hash(strconv.Itoa(*in.ExpectedRelease) + "\x00" + in.Notes)
	defaults, err := encodeRuleVariables(in.DefaultVars)
	if err != nil {
		return "", "", err
	}
	if in.DefaultVars != nil {
		fingerprint = hash("default-vars-v1\x00" + fingerprint + "\x00" + defaults)
	}
	if in.ExpectedDraft != "" {
		fingerprint = hash("expected-draft-v1\x00" + fingerprint + "\x00" + in.ExpectedDraft)
	}
	return defaults, fingerprint, nil
}

func verifyExpectedRuleDraft(ctx context.Context, tx *sql.Tx, slug, expected string) error {
	if expected == "" {
		return nil
	}
	files, err := sqlite.ReadRuleSetFiles(ctx, tx, slug, 0, true, true)
	if err != nil {
		return err
	}
	digest, err := ruleDraftDigest(files)
	if err != nil {
		return err
	}
	if digest != expected {
		return fault("VERSION_CONFLICT", "The draft changed. Review it again before publishing.")
	}
	return nil
}

func (s *Store) BindRuleSet(ctx context.Context, actor Actor, in RuleSetBinding) (RuleSetBinding, error) {
	if err := ownerOnly(actor); err != nil {
		return RuleSetBinding{}, err
	}
	if err := projectAccess(actor, in.Project); err != nil {
		return RuleSetBinding{}, err
	}
	if !validID(in.RuleSet) || (in.PinnedRelease != nil && *in.PinnedRelease < 1) {
		return RuleSetBinding{}, fault("VALIDATION", "Supply a rule set and optionally a positive pinned release.")
	}
	if err := validateOptionalCommandRequestID(in.RequestID); err != nil {
		return RuleSetBinding{}, err
	}
	return runKeyedReceiptCommand(ctx, s, actor, in.RequestID, func(tx *sql.Tx, receipts storage.ReceiptWriter) (RuleSetBinding, error) {
		if err := requireProject(ctx, tx, in.Project); err != nil {
			return RuleSetBinding{}, err
		}
		if err := requireRuleRepository(ctx, tx, in.Project, in.RepositoryID); err != nil {
			return RuleSetBinding{}, err
		}
		return in.Record(ctx, receipts, false, func() (RuleSetBinding, error) {
			latest, err := latestRuleSetRelease(ctx, tx, in.RuleSet)
			if err != nil {
				return RuleSetBinding{}, err
			}
			if latest == 0 || (in.PinnedRelease != nil && *in.PinnedRelease > latest) {
				return RuleSetBinding{}, fault("NOT_FOUND", "Requested rule set release not found.")
			}
			if in.Expected != nil {
				if err := checkRuleBinding(ctx, tx, in, *in.Expected); err != nil {
					return RuleSetBinding{}, err
				}
			}
			out := in.BindingValue()
			changed, err := sqlite.PutRuleSetBinding(ctx, tx, out)
			if err != nil || !changed {
				return out, err
			}
			return out, event(ctx, tx, in.Project, "", actor.ID, "project.rules_changed", in.RuleSet, s.now().UnixMilli())
		})
	})
}

func checkRuleBinding(ctx context.Context, tx *sql.Tx, binding RuleSetBinding, expected RuleSetBindingExpectation) error {
	match, err := sqlite.MatchRuleSetBinding(ctx, tx, binding, expected)
	if errors.Is(err, sql.ErrNoRows) {
		if !expected.Exists {
			return nil
		}
	} else if err != nil || (expected.Exists && match) {
		return err
	}
	return fault("VERSION_CONFLICT", "The rule set binding changed. Refresh it before saving.")
}

func (s *Store) UnbindRuleSet(ctx context.Context, actor Actor, in RuleSetBinding) (empty, error) {
	if err := ownerOnly(actor); err != nil {
		return empty{}, err
	}
	if err := projectAccess(actor, in.Project); err != nil {
		return empty{}, err
	}
	if !validID(in.RuleSet) {
		return empty{}, fault("VALIDATION", "A valid rule set slug is required.")
	}
	if err := validateOptionalCommandRequestID(in.RequestID); err != nil {
		return empty{}, err
	}
	in.Expected = &RuleSetBindingExpectation{Exists: true, PinnedRelease: in.PinnedRelease, Priority: in.Priority}
	_, err := runKeyedReceiptCommand(ctx, s, actor, in.RequestID, func(tx *sql.Tx, receipts storage.ReceiptWriter) (RuleSetBinding, error) {
		if err := requireRuleRepository(ctx, tx, in.Project, in.RepositoryID); err != nil {
			return RuleSetBinding{}, err
		}
		return in.Record(ctx, receipts, true, func() (RuleSetBinding, error) {
			if err := checkRuleBinding(ctx, tx, in, *in.Expected); err != nil {
				return RuleSetBinding{}, err
			}
			out := in.BindingValue()
			if err := sqlite.DeleteRuleSetBinding(ctx, tx, out); err != nil {
				return RuleSetBinding{}, err
			}
			return out, event(ctx, tx, in.Project, "", actor.ID, "project.rules_changed", in.RuleSet, s.now().UnixMilli())
		})
	})
	return empty{}, err
}

func requireRuleRepository(ctx context.Context, tx *sql.Tx, project, repo string) error {
	if repo == "" {
		return nil
	}
	if !validID(repo) {
		return fault("VALIDATION", "Use a valid repository binding ID.")
	}
	err := sqlite.CheckRuleRepositoryExists(ctx, tx, project, repo)
	if errors.Is(err, sql.ErrNoRows) {
		err = fault("NOT_FOUND", "Repository binding not found in the project.")
	}
	return err
}
