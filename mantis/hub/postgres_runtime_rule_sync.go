// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"net/http"

	"mantis.local/mantis/hub/storage"
)

func (s *PostgresRuntime) ruleWorkspaces() storage.RuntimeRuleWorkspaces {
	backend, _ := s.schema.(storage.RuntimeRuleWorkspaces)
	return backend
}

func (s *PostgresRuntime) runtimeRuleManifest(ctx context.Context, scope RuleSyncScope, selected storage.RuntimeRuleRendering) (string, error) {
	query := ruleSyncQuery(scope)
	filename, err := ruleOutputFilename(&query, false)
	if err != nil {
		return "", err
	}
	manifest, err := s.renderRuntimeRules(ctx, query, filename, selected)
	return manifest.Digest, err
}

func (s *PostgresRuntime) getRuleSync(ctx context.Context, actor Actor, in RuleSyncScope) (RuleSyncStatus, error) {
	if err := normalizeRuleSyncScope(actor, &in); err != nil {
		return RuleSyncStatus{}, err
	}
	return s.ruleWorkspaces().ReadRuntimeRuleSync(ctx, s.projectKey(in.Project), actor.runtimeCredential, in, s.runtimeRuleManifest)
}

func (s *PostgresRuntime) reportRuleSync(ctx context.Context, actor Actor, in RuleSyncReport) (RuleSyncReceipt, error) {
	if !writerTool.permits(actor) {
		return RuleSyncReceipt{}, fault("FORBIDDEN", "A project writing credential is required to record a rules sync.")
	}
	if err := normalizeRuleSyncScope(actor, &in.RuleSyncScope); err != nil {
		return RuleSyncReceipt{}, err
	}
	if !validID(in.RequestID) || in.ExpectedRevision == nil || *in.ExpectedRevision < 0 || !canonicalSnapshotDigest(in.ManifestDigest) {
		return RuleSyncReceipt{}, fault("VALIDATION", "Supply a request ID, reported manifest digest and expected sync revision.")
	}
	return s.ruleWorkspaces().WriteRuntimeRuleSync(ctx, s.projectKey(in.Project), actor.runtimeCredential, in, s.runtimeRuleManifest)
}

func (s *PostgresRuntime) listRuleSyncReceipts(ctx context.Context, actor Actor, in projectRef) ([]RuleSyncReceipt, error) {
	if err := projectAccess(actor, in.Project); err != nil {
		return nil, err
	}
	return s.ruleWorkspaces().ListRuntimeRuleSyncReceipts(ctx, s.projectKey(in.Project), actor.runtimeCredential)
}

func (s *PostgresRuntime) listRuleSyncStatuses(ctx context.Context, actor Actor, project string) ([]RuleSyncOverview, error) {
	if err := projectAccess(actor, project); err != nil {
		return nil, err
	}
	return s.ruleWorkspaces().ListRuntimeRuleSyncStatuses(ctx, s.projectKey(project), actor.runtimeCredential,
		func(ctx context.Context, scope RuleSyncScope, selected storage.RuntimeRuleRendering) (string, error) {
			digest, err := s.runtimeRuleManifest(ctx, scope, selected)
			if err != nil && PublicFault(err).Code == "RULE_TEMPLATE" {
				return "", nil
			}
			return digest, err
		})
}

func (s *PostgresRuntime) registerRuleWorkspaceRoutes(rest *http.ServeMux) {
	rest.HandleFunc("POST "+APIPrefix+"/rules/workspaces/status", action(s.getRuleSync))
	rest.HandleFunc("POST "+APIPrefix+"/rules/workspaces/sync", action(s.reportRuleSync))
	rest.HandleFunc("GET "+APIPrefix+"/projects/{project}/rule-sync-receipts", read(func(ctx context.Context, actor Actor, r *http.Request) ([]RuleSyncReceipt, error) {
		return s.listRuleSyncReceipts(ctx, actor, projectRef{Project: r.PathValue("project")})
	}))
	rest.HandleFunc("GET "+APIPrefix+"/projects/{project}/rule-sync-statuses", read(func(ctx context.Context, actor Actor, r *http.Request) ([]RuleSyncOverview, error) {
		return s.listRuleSyncStatuses(ctx, actor, r.PathValue("project"))
	}))
}
