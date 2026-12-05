// SPDX-License-Identifier: GPL-3.0-only
package hub

import "context"

type projectRef struct {
	Project string `json:"project"`
}

type changeRef struct {
	Project string `json:"project"`
	Change  string `json:"change"`
}

type agentRef struct {
	AgentID string `json:"agent_id"`
}

type auditQuery struct {
	Project string `json:"project"`
	After   int64  `json:"after,omitempty"`
}

func registerCollaborationTools(r *mcpRegistry, s *Store) {
	tool(r, ownerTool, "create_project", "Create a Hub project with its prerequisite policy. Reuse request_id to recover the original project.", s.CreateProject)
	tool(r, readerTool, "list_changes", "List the imported changes for a project.", func(ctx context.Context, a Actor, in projectRef) ([]Plan, error) {
		return s.Plans(ctx, a, in.Project)
	})
	tool(r, readerTool, "get_change", "Read one OpenSpec change summary by its project and change key.", s.getChange)
	registerWritebackTools(r, s)
	tool(r, readerTool, "get_latest_snapshot", "Read the latest authorized task snapshot and its version.", s.latestTaskSnapshot)
	tool(r, readerTool, "list_snapshots", "Read paginated snapshot metadata for a task.", s.listTaskSnapshots)
	tool(r, ownerTool, "publish_rule", "Publish a version of an existing project-bindable rule. Supply request_id to recover the result after a lost response.", s.PublishRule)
	tool(r, ownerTool, "bind_rule", "Bind a rule to a project and optionally pin the effective version. Supply request_id to recover the result after a lost response.", s.BindRule)
	tool(r, ownerTool, "create_rule_set", "Create a reusable rule set with no published release. Supply request_id to recover the original result after a lost response.", s.CreateRuleSet)
	tool(r, readerTool, "list_rule_sets", "List published rule sets selected for a project or repository. The Owner can list the library without a project.", s.ListRuleSets)
	tool(r, readerTool, "get_rule_set", "Read a selected rule set release or an explicitly authorized draft.", s.GetRuleSet)
	tool(r, ruleDraftTool, "put_rule_file", "Create an immutable draft file revision using the expected version. Supply request_id to recover the original result after a lost response.", s.PutRuleFile)
	tool(r, ownerTool, "release_rule_set", "Publish the current drafts as one immutable release.", s.ReleaseRuleSet)
	tool(r, ownerTool, "bind_rule_set", "Bind a released rule set to a project or repository. Reuse request_id to recover the original binding.", s.BindRuleSet)
	tool(r, ownerTool, "unbind_rule_set", "Remove an inspected rule binding. Reuse request_id to recover the removal confirmation.", s.UnbindRuleSet)
	tool(r, ruleOverrideTool, "put_project_rule_override", "Append, replace, or remove a project rule by its expected override version. Supply request_id to recover the original result if the response is lost.", s.PutProjectRuleOverride)
	tool(r, ruleOverrideTool, "get_project_rule_override", "Read an authorized override and its current editing version.", s.GetProjectRuleOverride)
	tool(r, ownerTool, "admin_put_rule_grant", "Grant or revoke rule editing for one credential, object and channel. Supply request_id to recover the original result if the response is lost.", s.PutRuleGrant)
	tool(r, ownerTool, "admin_list_rule_grants", "List an Agent's rule grants and their current revisions.", s.ListRuleGrants)
	tool(r, ownerTool, "get_project_rule_variables", "Read the configured project variables and revision for rule templates.", s.GetProjectRuleVariables)
	tool(r, ownerTool, "set_project_rule_variables", "Replace the project template variables using the expected revision. Reuse request_id after a lost response.", s.SetProjectRuleVariables)
	tool(r, readerTool, "get_rule_sync_status", "Read this identity's workspace receipt and compare it with the published manifest.", s.GetRuleSyncStatus)
	tool(r, writerTool, "report_rule_sync", "Record a verified workspace installation with an expected revision and stable request ID.", s.ReportRuleSync)
	tool(r, readerTool, "list_rule_sync_receipts", "List recent workspace receipts for this identity, or the whole project as Owner.", s.ListRuleSyncReceipts)
	registerAgentAdministrationTools(r, mcpAgentAdministration{
		enrollmentService: s, independentCredentials: s, agentProjectGrants: s,
		listAgents: s.Agents, createAgent: s.CreateAgent, rotate: s.RotateCredentials, renew: s.RenewCredentials, revoke: s.revokeAgent, events: s.Events,
	})
}
