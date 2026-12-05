// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"net/http"

	"mantis.local/mantis/hub/storage"
)

func (s *PostgresRuntime) putRuleGrant(ctx context.Context, actor Actor, in RuleGrantInput) (RuleGrant, error) {
	if err := validateRuleGrant(actor, in); err != nil {
		return RuleGrant{}, err
	}
	return s.ruleGrants().WriteRuntimeRuleGrant(ctx, s.tenant, actor.runtimeCredential, in)
}

func (s *PostgresRuntime) listRuleGrants(ctx context.Context, actor Actor, in RuleGrantActor) ([]RuleGrant, error) {
	if err := ownerOnly(actor); err != nil {
		return nil, err
	}
	if err := projectAccess(actor, in.Project); err != nil {
		return nil, err
	}
	if !validID(in.AgentID) {
		return nil, fault("VALIDATION", "A valid Agent ID is required.")
	}
	return s.ruleGrants().ListRuntimeRuleGrants(ctx, s.tenant, actor.runtimeCredential, in)
}

func (s *PostgresRuntime) getProjectRuleVariables(ctx context.Context, actor Actor, in projectRef) (ProjectRuleVariables, error) {
	if err := ownerOnly(actor); err != nil {
		return ProjectRuleVariables{}, err
	}
	if err := projectAccess(actor, in.Project); err != nil {
		return ProjectRuleVariables{}, err
	}
	return s.projectRuleEdits().ReadRuntimeRuleVariables(ctx, s.projectKey(in.Project), actor.runtimeCredential)
}

func (s *PostgresRuntime) setProjectRuleVariables(ctx context.Context, actor Actor, in ProjectRuleVariablesInput) (ProjectRuleVariables, error) {
	if err := ownerOnly(actor); err != nil {
		return ProjectRuleVariables{}, err
	}
	if err := projectAccess(actor, in.Project); err != nil {
		return ProjectRuleVariables{}, err
	}
	raw, err := prepareProjectRuleVariables(&in)
	if err != nil {
		return ProjectRuleVariables{}, err
	}
	return s.projectRuleEdits().WriteRuntimeRuleVariables(ctx, s.projectKey(in.Project), actor.runtimeCredential, in, raw)
}

func (s *PostgresRuntime) getProjectRuleOverride(ctx context.Context, actor Actor, in RuleOverrideQuery) (RuleOverride, error) {
	if err := projectAccess(actor, in.Project); err != nil {
		return RuleOverride{}, err
	}
	if err := normalizeRuleOverrideQuery(&in); err != nil {
		return RuleOverride{}, err
	}
	return s.projectRuleEdits().ReadRuntimeRuleOverride(ctx, s.projectKey(in.Project), actor.runtimeCredential, in)
}

func (s *PostgresRuntime) putProjectRuleOverride(ctx context.Context, actor Actor, in RuleOverrideInput) (RuleOverride, error) {
	if err := validateOptionalCommandRequestID(in.RequestID); err != nil {
		return RuleOverride{}, err
	}
	if err := projectAccess(actor, in.Project); err != nil {
		return RuleOverride{}, err
	}
	if err := normalizeRuleBlock(&in.Target, &in.MergeMode, in.LogicalPath, in.Body, in.ExpectedVersion, true); err != nil {
		return RuleOverride{}, err
	}
	if _, err := normalizeRuleDelivery(&in.RuleDelivery, in.Target, in.MergeMode); err != nil {
		return RuleOverride{}, err
	}
	template, err := ruleTemplateEnabled(in.Body, in.Template)
	if err != nil {
		return RuleOverride{}, err
	}
	return s.projectRuleEdits().WriteRuntimeRuleOverride(ctx, s.projectKey(in.Project), actor.runtimeCredential, in, template)
}

func (s *PostgresRuntime) projectRuleEdits() storage.RuntimeProjectRuleEdits {
	backend, _ := s.schema.(storage.RuntimeProjectRuleEdits)
	return backend
}

func (s *PostgresRuntime) registerProjectRuleEditTools(registry *mcpRegistry) {
	overrideAccess := ownerTool
	if s.ruleGrants() != nil {
		overrideAccess = ruleOverrideTool
	}
	tool(registry, overrideAccess, "put_project_rule_override", "Append, replace, or remove a rule by its expected override version. Supply request_id to recover the original result if the response is lost.", s.putProjectRuleOverride)
	tool(registry, overrideAccess, "get_project_rule_override", "Read an authorized project rule override.", s.getProjectRuleOverride)
	tool(registry, ownerTool, "get_project_rule_variables", "Read the project rule template variables and revision.", s.getProjectRuleVariables)
	tool(registry, ownerTool, "set_project_rule_variables", "Replace the project template variables using the expected revision. Reuse request_id after a lost response.", s.setProjectRuleVariables)
}

func (s *PostgresRuntime) registerProjectRuleEditRoutes(rest *http.ServeMux) {
	rest.HandleFunc("PUT "+APIPrefix+"/rule-variables", action(s.setProjectRuleVariables))
	rest.HandleFunc("GET "+APIPrefix+"/projects/{project}/rule-variables", read(func(ctx context.Context, actor Actor, r *http.Request) (ProjectRuleVariables, error) {
		return s.getProjectRuleVariables(ctx, actor, projectRef{Project: r.PathValue("project")})
	}))
	rest.HandleFunc("PUT "+APIPrefix+"/rule-overrides", action(s.putProjectRuleOverride))
	rest.HandleFunc("POST "+APIPrefix+"/rule-overrides/get", action(s.getProjectRuleOverride))
}

func (s *PostgresRuntime) ruleGrants() storage.RuntimeRuleGrants {
	backend, _ := s.schema.(storage.RuntimeRuleGrants)
	return backend
}

func (s *PostgresRuntime) registerRuleGrantTools(registry *mcpRegistry) {
	tool(registry, ownerTool, "admin_put_rule_grant", "Grant or revoke rule editing for one credential, object and channel. Supply request_id to recover the original result if the response is lost.", s.putRuleGrant)
	tool(registry, ownerTool, "admin_list_rule_grants", "Read an Agent's current rule grants.", s.listRuleGrants)
}

func (s *PostgresRuntime) registerRuleGrantRoutes(rest *http.ServeMux) {
	rest.HandleFunc("PUT "+APIPrefix+"/rule-grants", action(s.putRuleGrant))
	rest.HandleFunc("GET "+APIPrefix+"/projects/{project}/agents/{agent}/rule-grants", read(func(ctx context.Context, actor Actor, r *http.Request) ([]RuleGrant, error) {
		return s.listRuleGrants(ctx, actor, RuleGrantActor{Project: r.PathValue("project"), AgentID: r.PathValue("agent")})
	}))
}
