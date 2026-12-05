// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"math"
	"strings"
	"unicode/utf8"

	"mantis.local/mantis/hub/storage"
)

type runtimeRuleVariables struct {
	Name     string
	Raw      string
	Revision int
}

func validRuntimeRuleVariablesName(name string) bool {
	return len(name) <= 256 && utf8.ValidString(name) && strings.TrimSpace(name) == name
}

func projectRuleVariables(project runtimeProject) (storage.ProjectRuleVariables, error) {
	out := storage.ProjectRuleVariables{Project: project.ID, Name: project.ID, Variables: map[string]any{}}
	if project.RuleVariables == nil {
		return out, nil
	}
	vars := project.RuleVariables
	if vars.Revision < 1 || vars.Revision > math.MaxInt32 || !validRuntimeRuleVariablesName(vars.Name) {
		return storage.ProjectRuleVariables{}, ErrNodeIntegrity
	}
	values, err := decodeRuntimeRuleDefaults(vars.Raw)
	if err != nil {
		return storage.ProjectRuleVariables{}, ErrNodeIntegrity
	}
	if vars.Name != "" {
		out.Name = vars.Name
	}
	out.Variables, out.Revision = values, vars.Revision
	return out, nil
}

func (s *TenantStore) ReadRuntimeRuleVariables(ctx context.Context, key storage.ProjectKey, credential string) (
	_ storage.ProjectRuleVariables, resultErr error,
) {
	var empty storage.ProjectRuleVariables
	if !validProject(key) {
		return empty, runtimeFault("VALIDATION", "Supply a valid project.")
	}
	snap, err := s.OpenSnapshot(ctx, key.Tenant)
	if err != nil {
		return empty, err
	}
	defer snap.finishSnapshotRead(ctx, &resultErr)
	project, err := ownerProject(ctx, snap, key, credential)
	if err != nil {
		return empty, err
	}
	return projectRuleVariables(project)
}

// WriteRuntimeRuleVariables commits the replacement and its project event at the same root.
func (s *TenantStore) WriteRuntimeRuleVariables(ctx context.Context, key storage.ProjectKey, credential string,
	in storage.ProjectRuleVariablesInput, raw string) (storage.ProjectRuleVariables, error) {
	var empty storage.ProjectRuleVariables
	in.Name = strings.TrimSpace(in.Name)
	if !validProject(key) || in.Project != key.Project || in.ExpectedRevision == nil || *in.ExpectedRevision < 0 ||
		*in.ExpectedRevision >= math.MaxInt32 || !validRuntimeRuleVariablesName(in.Name) {
		return empty, runtimeFault("VALIDATION", "Supply the project, expected revision and optional display name.")
	}
	values, err := decodeRuntimeRuleDefaults(raw)
	if err != nil {
		return empty, err
	}
	plan := func(tx *runtimeMutation, receipts runtimeKeyedReceipts[storage.CommandKey]) (storage.ProjectRuleVariables, error) {
		project, err := ownerProject(ctx, tx.snapshot, key, credential)
		if err != nil {
			return empty, err
		}
		return in.Record(ctx, receipts, raw, func() (storage.ProjectRuleVariables, error) {
			prior, err := projectRuleVariables(project)
			if err != nil {
				return empty, err
			}
			if prior.Revision != *in.ExpectedRevision {
				return empty, runtimeFault("VERSION_CONFLICT", "Project rule variables changed. Read their current revision.")
			}
			project.RuleVariables = &runtimeRuleVariables{Name: in.Name, Raw: raw, Revision: prior.Revision + 1}
			out := storage.ProjectRuleVariables{Project: key.Project, Name: in.Name, Variables: values, Revision: prior.Revision + 1}
			if out.Name == "" {
				out.Name = key.Project
			}
			return out, tx.recordProjectRulesChanged(&project, runtimeOwner, "variables")
		})
	}
	out, err := runRuntimeKeyedCommand(ctx, s, key.Tenant, in.RequestID, credentialReceiptKey, plan)
	if in.RequestID != "" {
		return out, reconcileRuleMutation(err, "Replay the original variables request with the same identifier and parameters to reconcile the result.")
	}
	return out, reconcileRuleMutation(err, "Read the current project variables before retrying this edit.")
}

func (tx *runtimeMutation) recordProjectRulesChanged(project *runtimeProject, author, status string) error {
	if err := tx.event(project, storage.RuntimeProjectEvent{Actor: author, Kind: "project.rules_changed",
		Status: status, At: tx.snapshot.observedTime()}); err != nil {
		return err
	}
	return tx.put("project/"+project.ID, project)
}
