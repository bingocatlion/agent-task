// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"cmp"
	"context"
	"math"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/repoidentity"
)

const (
	ruleOverrideFamily      = "rule-override"
	ruleOverrideIndexFamily = "rule-overrides"
)

type runtimeRuleOverride struct {
	Value      storage.RuleOverride
	Author     string
	ModifiedAt time.Time
}

func ruleOverrideIndexKey(project, repo string) string {
	key := ruleOverrideIndexFamily + "/" + project
	if repo != "" {
		key += "/" + repo
	}
	return key
}

func ruleOverrideKey(project string, ref storage.RuleOverrideKey) string {
	return ruleOverrideFamily + "/" + project + "/" + contentRef([]byte(ref.RepositoryID+"\x00"+ref.LogicalPath+"\x00"+ref.Target))
}

func compareRuleOverrideKeys(a, b storage.RuleOverrideKey) int {
	return cmp.Or(cmp.Compare(a.LogicalPath, b.LogicalPath), cmp.Compare(a.Target, b.Target))
}

func validRuleOverrideKey(ref storage.RuleOverrideKey) bool {
	return (ref.RepositoryID == "" || storage.ValidRuntimeIdentifier(ref.RepositoryID)) &&
		ref.LogicalPath != "." && repoidentity.OpenSpecRoot(ref.LogicalPath) &&
		(ref.Target == "all" || ref.Target == "codex" || ref.Target == "claude" || ref.Target == "cursor")
}

func validRuleOverrideContent(in storage.RuleOverrideInput) bool {
	switch in.MergeMode {
	case "remove":
		return in.Body == ""
	case "append", "replace":
		return len(in.Body) <= 64*1024 && utf8.ValidString(in.Body) && strings.TrimSpace(in.Body) != ""
	default:
		return false
	}
}

func validRuleOverrideRefs(repo string, refs []storage.RuleOverrideKey) bool {
	if len(refs) == 0 {
		return false
	}
	for i, ref := range refs {
		if ref.RepositoryID != repo || !validRuleOverrideKey(ref) || ref.Version < 1 || ref.Version > math.MaxInt32 ||
			(i > 0 && compareRuleOverrideKeys(refs[i-1], ref) >= 0) {
			return false
		}
	}
	return true
}

func (row runtimeRuleOverride) matches(project string, ref storage.RuleOverrideKey) bool {
	value := row.Value
	return value.Project == project && value.RepositoryID == ref.RepositoryID && value.LogicalPath == ref.LogicalPath &&
		value.Target == ref.Target && value.Version == ref.Version && value.Template != nil &&
		value.ExpectedVersion == nil && value.RequestID == "" && storage.ValidRuntimeIdentifier(row.Author) &&
		!row.ModifiedAt.IsZero() && validRuleOverrideContent(value.RuleOverrideInput)
}

func readRuleOverrideRefs(ctx context.Context, snap Snapshot, project, repo string) ([]storage.RuleOverrideKey, error) {
	refs, found, err := record[[]storage.RuleOverrideKey](ctx, snap, ruleOverrideIndexKey(project, repo))
	if err == nil && found && !validRuleOverrideRefs(repo, refs) {
		return nil, ErrNodeIntegrity
	}
	return refs, err
}

func readRuleOverride(ctx context.Context, snap Snapshot, project string, ref storage.RuleOverrideKey) (runtimeRuleOverride, error) {
	row, found, err := record[runtimeRuleOverride](ctx, snap, ruleOverrideKey(project, ref))
	if err == nil && (!found || !row.matches(project, ref)) {
		return runtimeRuleOverride{}, ErrNodeIntegrity
	}
	return row, err
}

func requireRuleOverrideRepository(ctx context.Context, snap Snapshot, key storage.ProjectKey, repo string) error {
	if repo == "" {
		return nil
	}
	return requireRuntimeRepository(ctx, snap, storage.RuntimeRepositoryRef{ProjectKey: key, RepositoryID: repo})
}

func (s *TenantStore) ReadRuntimeRuleOverride(ctx context.Context, key storage.ProjectKey, credential string, in storage.RuleOverrideQuery) (
	_ storage.RuleOverride, resultErr error,
) {
	var empty storage.RuleOverride
	ref := storage.RuleOverrideKey{RepositoryID: in.RepositoryID, LogicalPath: in.LogicalPath, Target: in.Target}
	if !validProject(key) || in.Project != key.Project || !validRuleOverrideKey(ref) {
		return empty, runtimeFault("VALIDATION", "Supply a project, optional repository, logical path and supported target.")
	}
	snap, err := s.OpenSnapshot(ctx, key.Tenant)
	if err != nil {
		return empty, err
	}
	defer snap.finishSnapshotRead(ctx, &resultErr)
	if _, err := authorizeRuntimeRuleEdit(ctx, snap, key.Project, credential, storage.ProjectRuleResource, key.Project, storage.EditRuleOverride); err != nil {
		return empty, err
	}
	if err := requireRuleOverrideRepository(ctx, snap, key, in.RepositoryID); err != nil {
		return empty, err
	}
	refs, err := readRuleOverrideRefs(ctx, snap, key.Project, in.RepositoryID)
	if err != nil {
		return empty, err
	}
	index, found := slices.BinarySearchFunc(refs, ref, compareRuleOverrideKeys)
	if !found {
		return empty, runtimeFault("NOT_FOUND", "Project rule override not found.")
	}
	row, err := readRuleOverride(ctx, snap, key.Project, refs[index])
	if err != nil {
		return empty, err
	}
	out := row.Value
	out.ExpectedVersion = &out.Version
	return out, nil
}

func (s *TenantStore) WriteRuntimeRuleOverride(ctx context.Context, key storage.ProjectKey, credential string,
	in storage.RuleOverrideInput, template bool) (storage.RuleOverride, error) {
	var empty storage.RuleOverride
	ref := storage.RuleOverrideKey{RepositoryID: in.RepositoryID, LogicalPath: in.LogicalPath, Target: in.Target}
	if !validProject(key) || in.Project != key.Project || !validRuleOverrideKey(ref) || in.ExpectedVersion == nil ||
		*in.ExpectedVersion < 0 || *in.ExpectedVersion >= math.MaxInt32 || !validRuleOverrideContent(in) {
		return empty, runtimeFault("VALIDATION", "Supply a rule override, expected version and valid body.")
	}
	plan := func(tx *runtimeMutation, receipts runtimeKeyedReceipts[storage.CommandKey]) (storage.RuleOverride, error) {
		access, err := authorizeRuntimeRuleEdit(ctx, tx.snapshot, key.Project, credential, storage.ProjectRuleResource, key.Project, storage.EditRuleOverride)
		if err != nil {
			return empty, err
		}
		project, err := projectRecord(ctx, tx.snapshot, key.Project)
		if err != nil {
			return empty, err
		}
		tx.deadline = access.expires
		if err := requireRuleOverrideRepository(ctx, tx.snapshot, key, in.RepositoryID); err != nil {
			return empty, err
		}
		return in.Record(ctx, receipts, access.actor, contentRef([]byte(credential)), template, func(in storage.RuleOverrideInput) (storage.RuleOverride, error) {
			return tx.writeRuleOverride(ctx, &project, ref, in, template, access.actor.ID)
		})
	}
	out, err := runRuntimeKeyedCommand(ctx, s, key.Tenant, in.RequestID, credentialReceiptKey, plan)
	return out, reconcileRequestMutation(in.RequestID, err, "Read the current rule override before retrying this edit.")
}

func (tx *runtimeMutation) writeRuleOverride(ctx context.Context, project *runtimeProject, ref storage.RuleOverrideKey,
	in storage.RuleOverrideInput, template bool, author string) (storage.RuleOverride, error) {
	var empty storage.RuleOverride
	refs, err := readRuleOverrideRefs(ctx, tx.snapshot, project.ID, in.RepositoryID)
	if err != nil {
		return empty, err
	}
	index, found := slices.BinarySearchFunc(refs, ref, compareRuleOverrideKeys)
	var prior int
	if found {
		if _, err := readRuleOverride(ctx, tx.snapshot, project.ID, refs[index]); err != nil {
			return empty, err
		}
		prior = refs[index].Version
	}
	if prior != *in.ExpectedVersion {
		return empty, runtimeFault("VERSION_CONFLICT", "The rule override changed. Read its current version before editing.")
	}
	ref.Version = prior + 1
	out := storage.RuleOverride{RuleOverrideInput: in, Version: ref.Version}
	out.Template = &template
	row := runtimeRuleOverride{Value: out, Author: author, ModifiedAt: tx.snapshot.observedTime()}
	row.Value.ExpectedVersion = nil
	if err := tx.put(ruleOverrideKey(project.ID, ref), row); err != nil {
		return empty, err
	}
	if found {
		refs[index] = ref
	} else {
		refs = slices.Insert(refs, index, ref)
	}
	if err := tx.put(ruleOverrideIndexKey(project.ID, in.RepositoryID), refs); err != nil {
		return empty, err
	}
	return out, tx.recordProjectRulesChanged(project, author, in.LogicalPath)
}

func readEffectiveRuleOverrides(ctx context.Context, snap Snapshot, scope storage.RuleSetScope, target string) ([]storage.RuntimeRuleBlock, error) {
	repos := []string{""}
	if scope.RepositoryID != "" {
		repos = append(repos, scope.RepositoryID)
	}
	var out []storage.RuntimeRuleBlock
	for _, repo := range repos {
		refs, err := readRuleOverrideRefs(ctx, snap, scope.Project, repo)
		if err != nil {
			return nil, err
		}
		for _, ref := range refs {
			if ref.Target != "all" && ref.Target != target {
				continue
			}
			row, err := readRuleOverride(ctx, snap, scope.Project, ref)
			if err != nil {
				return nil, err
			}
			override := row.Value
			file := storage.RuleFileVersion{RuleDelivery: override.RuleDelivery, LogicalPath: ref.LogicalPath, Target: ref.Target,
				MergeMode: override.MergeMode, Version: override.Version, Body: override.Body, Template: *override.Template}
			out = append(out, storage.RuntimeRuleBlock{File: file, Layer: 3, Defaults: "{}",
				Selection: storage.RuleSetSelection{RepositoryID: ref.RepositoryID}})
		}
	}
	return out, nil
}
