// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"net/http"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"mantis.local/mantis/hub/storage"
)

func (s *PostgresRuntime) rulePublishing() storage.RuntimeRulePublishing {
	backend, _ := s.schema.(storage.RuntimeRulePublishing)
	return backend
}

func (s *PostgresRuntime) ruleBindings() storage.RuntimeRuleBindings {
	backend, _ := s.schema.(storage.RuntimeRuleBindings)
	return backend
}

func (s *PostgresRuntime) ruleRenderer() storage.RuntimeRuleRenderer {
	backend, _ := s.schema.(storage.RuntimeRuleRenderer)
	return backend
}

func (s *PostgresRuntime) legacyRules() storage.RuntimeLegacyRules {
	backend, _ := s.schema.(storage.RuntimeLegacyRules)
	return backend
}

func (s *PostgresRuntime) publishLegacyRule(ctx context.Context, actor Actor, in RuleInput) (Rule, error) {
	if err := ownerOnly(actor); err != nil {
		return Rule{}, err
	}
	if err := validateRuleInput(in); err != nil {
		return Rule{}, err
	}
	return s.legacyRules().PublishRuntimeLegacyRule(ctx, s.tenant, actor.runtimeCredential, in)
}

func (s *PostgresRuntime) bindLegacyRule(ctx context.Context, actor Actor, in RuleBinding) (RuleBinding, error) {
	if err := ownerOnly(actor); err != nil {
		return RuleBinding{}, err
	}
	if err := projectAccess(actor, in.Project); err != nil {
		return RuleBinding{}, err
	}
	if err := validateOptionalCommandRequestID(in.RequestID); err != nil {
		return RuleBinding{}, err
	}
	return s.legacyRules().BindRuntimeLegacyRule(ctx, s.projectKey(in.Project), actor.runtimeCredential, in)
}

func (s *PostgresRuntime) createRuleSet(ctx context.Context, actor Actor, in RuleSetInput) (RuleSet, error) {
	if err := ownerOnly(actor); err != nil {
		return RuleSet{}, err
	}
	defaults, err := prepareRuleSet(&in)
	if err != nil {
		return RuleSet{}, err
	}
	return s.rulePublishing().CreateRuntimeRuleSet(ctx, s.tenant, actor.runtimeCredential, in, defaults)
}

func (s *PostgresRuntime) putRuleFile(ctx context.Context, actor Actor, in RuleFileInput) (RuleFileVersion, error) {
	selector, _, err := normalizeRuleFile(&in)
	if err != nil {
		return RuleFileVersion{}, err
	}
	template, err := ruleTemplateEnabled(in.Body, in.Template)
	if err != nil {
		return RuleFileVersion{}, err
	}
	return s.rulePublishing().WriteRuntimeRuleFile(ctx, s.tenant, actor.runtimeCredential, in, selector, template)
}

func (s *PostgresRuntime) releaseRuleSet(ctx context.Context, actor Actor, in RuleSetReleaseInput) (RuleSetRelease, error) {
	if err := ownerOnly(actor); err != nil {
		return RuleSetRelease{}, err
	}
	defaults, fingerprint, err := prepareRuleRelease(in)
	if err != nil {
		return RuleSetRelease{}, err
	}
	return s.rulePublishing().ReleaseRuntimeRuleSet(ctx, s.tenant, actor.runtimeCredential, in, defaults, fingerprint)
}

func (s *PostgresRuntime) bindRuleSet(ctx context.Context, actor Actor, in RuleSetBinding) (RuleSetBinding, error) {
	return s.changeRuleBinding(ctx, actor, in, false)
}

func (s *PostgresRuntime) unbindRuleSet(ctx context.Context, actor Actor, in RuleSetBinding) (empty, error) {
	in.Expected = &RuleSetBindingExpectation{Exists: true, PinnedRelease: in.PinnedRelease, Priority: in.Priority}
	_, err := s.changeRuleBinding(ctx, actor, in, true)
	return empty{}, err
}

func (s *PostgresRuntime) changeRuleBinding(ctx context.Context, actor Actor, in RuleSetBinding, remove bool) (RuleSetBinding, error) {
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
	return s.ruleBindings().SetRuntimeRuleBinding(ctx, s.tenant, actor.runtimeCredential, in, remove)
}

func (s *PostgresRuntime) listRuleSets(ctx context.Context, actor Actor, in RuleSetScope) ([]RuleSetSelection, error) {
	if in.Project != "" || in.RepositoryID != "" {
		if err := projectAccess(actor, in.Project); err != nil {
			return nil, err
		}
	}
	return s.rulePublishing().ListRuntimeRuleSets(ctx, s.tenant, actor.runtimeCredential, in)
}

func (s *PostgresRuntime) readRuleSet(ctx context.Context, actor Actor, in RuleSetQuery) (RuleSetDetails, error) {
	if !validID(in.RuleSet) || in.Release < 0 || (in.Draft && in.Release != 0) {
		return RuleSetDetails{}, fault("VALIDATION", "Supply the rule set and either a release or a draft selection.")
	}
	if in.Project != "" || in.RepositoryID != "" {
		if err := projectAccess(actor, in.Project); err != nil {
			return RuleSetDetails{}, err
		}
	}
	return s.rulePublishing().ReadRuntimeRuleSet(ctx, s.tenant, actor.runtimeCredential, in)
}

func (s *PostgresRuntime) rules(ctx context.Context, actor Actor, in RuleQuery) (EffectiveRules, error) {
	if err := projectAccess(actor, in.Project); err != nil {
		return EffectiveRules{}, err
	}
	renderer := s.ruleRenderer()
	if renderer == nil {
		return EffectiveRules{}, fault("NOT_FOUND", "Rules are unavailable on this Hub backend.")
	}
	if in.TaskID != "" && !validID(in.TaskID) {
		return EffectiveRules{}, fault("VALIDATION", "A valid task identifier is required.")
	}
	filename, err := ruleOutputFilename(&in, in.TaskID != "")
	if err != nil {
		return EffectiveRules{}, err
	}
	selected, err := renderer.ReadRuntimeRuleRendering(ctx, s.projectKey(in.Project), actor.runtimeCredential, in.RepositoryID, in.TaskID, in.Target)
	if err != nil {
		return EffectiveRules{}, err
	}
	return s.renderRuntimeRules(ctx, in, filename, selected)
}

func (s *PostgresRuntime) renderRuntimeRules(ctx context.Context, in RuleQuery, filename string, selected storage.RuntimeRuleRendering) (EffectiveRules, error) {
	blocks := map[string]mergedRuleBlock{}
	layers := [...]string{"global", "project", "repository", "override"}
	for _, block := range selected.Blocks {
		file, set := block.File, block.Selection
		source := RuleBlockSource{RuleDelivery: file.RuleDelivery, RuleSet: set.RuleSet, RepositoryID: set.RepositoryID,
			Release: set.Release, Version: file.Version, Target: file.Target, MergeMode: file.MergeMode,
			Layer: layers[block.Layer], Priority: set.Priority, AppliesToLabels: file.AppliesToLabels}
		if len(file.AppliesToLabels) > 0 {
			source.Layer = "task"
		}
		mergeRuleBlock(blocks, file.LogicalPath, source, ruleRenderBody{body: file.Body, defaults: block.Defaults, template: file.Template})
	}
	var content strings.Builder
	writeRuleHeader(in, &content)
	out := EffectiveRules{Filename: filename, Rules: []Rule{}}
	for _, rule := range selected.LegacyRules {
		appendLegacyRule(&out, &content, rule)
	}
	err := appendRuleBlocks(ctx, in, blocks, &out, &content, func() (ruleTemplateContext, error) {
		repo := map[string]string{}
		if selected.DefaultBranch != "" {
			repo["default_branch"] = selected.DefaultBranch
		}
		return newRuleTemplateContext(in, selected.Variables.Name, s.publicURL, repo, selected.Variables.Variables), nil
	})
	if err != nil {
		return EffectiveRules{}, err
	}
	return finalizeRuleOutput(in, out, content.String()), nil
}

func (s *PostgresRuntime) mcpRulesResource(ctx context.Context, request *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
	return readRulesResource(ctx, request, s.rules)
}

func (s *PostgresRuntime) registerLegacyRuleTools(registry *mcpRegistry) {
	tool(registry, ownerTool, "publish_rule", "Publish a version of an existing project-bindable rule. Supply request_id to recover the result after a lost response.", s.publishLegacyRule)
	tool(registry, ownerTool, "bind_rule", "Bind a rule to a project and optionally pin the effective version. Supply request_id to recover the result after a lost response.", s.bindLegacyRule)
}

func (s *PostgresRuntime) registerRuleWorkspaceTools(registry *mcpRegistry) {
	tool(registry, readerTool, "get_rule_sync_status", "Read this identity's workspace rule sync status.", s.getRuleSync)
	tool(registry, writerTool, "report_rule_sync", "Confirm a workspace manifest after installation.", s.reportRuleSync)
	tool(registry, readerTool, "list_rule_sync_receipts", "Read recent authorized workspace rule sync receipts.", s.listRuleSyncReceipts)
}

func (s *PostgresRuntime) registerRulePublicationTools(registry *mcpRegistry) {
	draftAccess, readAccess := ownerTool, ownerTool
	if s.ruleGrants() != nil {
		draftAccess = ruleDraftTool
	}
	if s.ruleBindings() != nil {
		readAccess = readerTool
	}
	tool(registry, ownerTool, "create_rule_set", "Create a rule set with no published release. Supply request_id to recover the original result after a lost response.", s.createRuleSet)
	tool(registry, draftAccess, "put_rule_file", "Write a draft rule file revision. Supply request_id to recover the original result after a lost response.", s.putRuleFile)
	tool(registry, ownerTool, "release_rule_set", "Publish an immutable rule set release.", s.releaseRuleSet)
	tool(registry, readAccess, "list_rule_sets", "List rule sets visible in the selected scope.", s.listRuleSets)
	tool(registry, readAccess, "get_rule_set", "Read a visible rule set release.", s.readRuleSet)
}

func (s *PostgresRuntime) registerLegacyRuleRoutes(rest *http.ServeMux) {
	rest.HandleFunc("POST "+APIPrefix+"/rules", action(s.publishLegacyRule))
	rest.HandleFunc("POST "+APIPrefix+"/rules/bind", action(s.bindLegacyRule))
}

func (s *PostgresRuntime) registerRuleBindingTools(registry *mcpRegistry) {
	tool(registry, ownerTool, "bind_rule_set", "Bind a project or repository to a rule set. Reuse request_id to recover the original binding.", s.bindRuleSet)
	tool(registry, ownerTool, "unbind_rule_set", "Remove an inspected rule binding. Reuse request_id to recover the removal confirmation.", s.unbindRuleSet)
}

func (s *PostgresRuntime) registerRuleBindingRoutes(rest *http.ServeMux) {
	rest.HandleFunc("PUT "+APIPrefix+"/rule-sets/bindings", action(s.bindRuleSet))
	rest.HandleFunc("DELETE "+APIPrefix+"/rule-sets/bindings", action(s.unbindRuleSet))
	rest.HandleFunc("GET "+APIPrefix+"/projects/{project}/rule-management", read(func(ctx context.Context, actor Actor, r *http.Request) (RuleManagement, error) {
		project := r.PathValue("project")
		if err := projectAccess(actor, project); err != nil {
			return RuleManagement{}, err
		}
		return s.ruleBindings().ReadRuntimeRuleManagement(ctx, s.projectKey(project), actor.runtimeCredential, r.URL.Query().Get("repository_id"))
	}))
}

func (s *PostgresRuntime) registerRulePublicationRoutes(rest *http.ServeMux) {
	rest.HandleFunc("POST "+APIPrefix+"/rule-sets", action(s.createRuleSet))
	rest.HandleFunc("PUT "+APIPrefix+"/rule-sets/files", action(s.putRuleFile))
	rest.HandleFunc("POST "+APIPrefix+"/rule-sets/releases", action(s.releaseRuleSet))
	rest.HandleFunc("GET "+APIPrefix+"/rule-sets", read(func(ctx context.Context, actor Actor, r *http.Request) ([]RuleSetSelection, error) {
		return s.listRuleSets(ctx, actor, ruleSetScopeFromQuery(r))
	}))
	rest.HandleFunc("GET "+APIPrefix+"/rule-sets/{slug}", read(func(ctx context.Context, actor Actor, r *http.Request) (RuleSetDetails, error) {
		in, err := ruleSetQueryFromRequest(r)
		if err != nil {
			return RuleSetDetails{}, err
		}
		return s.readRuleSet(ctx, actor, in)
	}))
}
