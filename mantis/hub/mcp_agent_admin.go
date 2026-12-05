// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"

	"mantis.local/mantis/hub/storage"
)

type mcpAgentAdministration struct {
	enrollmentService
	independentCredentials
	agentProjectGrants
	listAgents  func(context.Context, Actor, string) ([]Presence, error)
	createAgent func(context.Context, Actor, AgentInput) (IssuedAgent, error)
	rotate      func(context.Context, Actor, string, RotateCredentialInput) (AgentCredentialStatus, error)
	renew       func(context.Context, Actor, string, RenewCredentialInput) (AgentCredentialStatus, error)
	revoke      func(context.Context, Actor, string, string) error
	events      func(context.Context, Actor, string, int64) (EventPage, error)
}

type mcpEnrollmentInput struct {
	projectRef
	Scope     string `json:"scope,omitempty"`
	RequestID string `json:"request_id,omitempty"`
	Name      string `json:"name,omitempty"` // Accepted for compatibility with the previous direct tool schema.
}

func registerAgentAdministrationTools(r *mcpRegistry, service mcpAgentAdministration) {
	registerAgentCoreTools(r, service.createAgent, service.revoke, service.events)
	tool(r, ownerTool, "admin_list_agents", "List project Agent identities and credential metadata without tokens.", func(ctx context.Context, a Actor, in projectRef) ([]Presence, error) {
		return service.listAgents(ctx, a, in.Project)
	})
	registerDirectEnrollmentAdminTool(r, service.enrollmentService)
	tool(r, ownerTool, "admin_rotate_agent", "Replace the primary credential immediately. Reuse request_id after a lost response.", func(ctx context.Context, a Actor, in struct {
		agentRef
		RequestID string `json:"request_id,omitempty"`
	}) (IssuedAgent, error) {
		out, err := service.rotate(ctx, a, in.AgentID, RotateCredentialInput{RequestID: in.RequestID})
		return IssuedAgent{Actor: out.Actor, Token: out.Token, Expires: out.Expires}, err
	})
	registerEnrollmentAdminTools(r, service.enrollmentService)
	registerCredentialAdminTools(r, service)
	registerProjectGrantAdminTools(r, service.agentProjectGrants)
}

func registerDirectEnrollmentAdminTool(r *mcpRegistry, service directEnrollmentService) {
	tool(r, ownerTool, "admin_create_enrollment", "Issue a one-time enrollment code. Reuse request_id to recover its original unused code.", func(ctx context.Context, a Actor, in mcpEnrollmentInput) (EnrollCode, error) {
		return service.CreateEnrollment(ctx, a, AgentInput{Project: in.Project, Scope: in.Scope, RequestID: in.RequestID})
	})
}

func registerAgentCoreTools(r *mcpRegistry, create func(context.Context, Actor, AgentInput) (IssuedAgent, error),
	revoke func(context.Context, Actor, string, string) error, events func(context.Context, Actor, string, int64) (EventPage, error)) {
	tool(r, ownerTool, "admin_create_agent", "Issue a project-bound Agent credential. Store the returned token securely.", create)
	tool(r, ownerTool, "admin_revoke_agent", "Deactivate an Agent and revoke all of its credentials. Reuse request_id to recover the original confirmation.", func(ctx context.Context, a Actor, in struct {
		agentRef
		RequestID string `json:"request_id,omitempty"`
	}) (empty, error) {
		return empty{}, revoke(ctx, a, in.AgentID, in.RequestID)
	})
	tool(r, ownerTool, "admin_audit_query", "Read one project's audit events after a cursor.", func(ctx context.Context, a Actor, in auditQuery) (EventPage, error) {
		return events(ctx, a, in.Project, in.After)
	})
}

func registerEnrollmentAdminTools(r *mcpRegistry, service enrollmentService) {
	tool(r, ownerTool, "admin_create_approval_enrollment", "Issue a one-time approval enrollment code. Reuse request_id to recover its original unused code.", func(ctx context.Context, a Actor, in mcpEnrollmentInput) (EnrollCode, error) {
		return service.CreateApprovalEnrollment(ctx, a, AgentInput{Project: in.Project, Scope: in.Scope, RequestID: in.RequestID})
	})
	tool(r, ownerTool, "admin_list_registrations", "List pending and recently decided registrations for one project.", func(ctx context.Context, a Actor, in projectRef) ([]AgentRegistration, error) {
		return service.ListRegistrations(ctx, a, in.Project)
	})
	tool(r, ownerTool, "admin_decide_registration", "Approve or reject an Agent registration. Reuse request_id to recover a decision receipt.", func(ctx context.Context, a Actor, in struct {
		projectRef
		RegistrationReference
		RegistrationDecision
	}) (AgentRegistration, error) {
		return service.DecideRegistration(ctx, a, in.Project, in.ID, in.RegistrationDecision)
	})
}

func registerCredentialAdminTools(r *mcpRegistry, service mcpAgentAdministration) {
	registerIndependentCredentialTools(r, service.independentCredentials)
	registerPrimaryCredentialTools(r, service.rotate, service.renew)
}

func registerPrimaryCredentialTools(r *mcpRegistry,
	rotate func(context.Context, Actor, string, RotateCredentialInput) (AgentCredentialStatus, error),
	renew func(context.Context, Actor, string, RenewCredentialInput) (AgentCredentialStatus, error),
) {
	tool(r, ownerTool, "admin_rotate_credential", "Replace the primary credential with optional grace and lifetime. Reuse request_id after a lost response.", func(ctx context.Context, a Actor, in struct {
		agentRef
		RotateCredentialInput
	}) (AgentCredentialStatus, error) {
		return rotate(ctx, a, in.AgentID, in.RotateCredentialInput)
	})
	tool(r, ownerTool, "admin_renew_credential", "Extend an active primary credential without returning its token. Reuse request_id after a lost response.", func(ctx context.Context, a Actor, in struct {
		agentRef
		RenewCredentialInput
	}) (AgentCredentialStatus, error) {
		return renew(ctx, a, in.AgentID, in.RenewCredentialInput)
	})
}

func registerIndependentCredentialTools(r *mcpRegistry, service independentCredentials) {
	tool(r, ownerTool, "admin_list_credentials", "List credential metadata for an Agent without tokens.", func(ctx context.Context, a Actor, in struct {
		agentRef
		Before int64 `json:"before_generation,omitempty"`
	}) (AgentCredentialPage, error) {
		return service.ListCredentials(ctx, a, in.AgentID, in.Before)
	})
	tool(r, ownerTool, "admin_issue_credential", "Issue an independent Agent credential with optional project, channel and resource restrictions. Reuse request_id after a lost response.", func(ctx context.Context, a Actor, in struct {
		agentRef
		IssueCredentialInput
	}) (AgentCredentialStatus, error) {
		return service.IssueCredential(ctx, a, in.AgentID, in.IssueCredentialInput)
	})
	tool(r, ownerTool, "admin_revoke_credential", "Revoke one credential and reuse request_id after a lost response.", func(ctx context.Context, a Actor, in struct {
		agentRef
		TokenID   string `json:"token_id"`
		RequestID string `json:"request_id,omitempty"`
	}) (empty, error) {
		return empty{}, service.revokeCredential(ctx, a, in.AgentID, in.TokenID, in.RequestID)
	})
}

type mcpProjectGrant struct {
	agentRef
	projectRef
	projectGrantInput
}

func registerProjectGrantAdminTools(r *mcpRegistry, service agentProjectGrants) {
	tool(r, ownerTool, "admin_list_project_grants", "List an Agent's project grants and their revisions.", func(ctx context.Context, a Actor, in agentRef) (projectGrantList, error) {
		if err := validateProjectGrantActor(a, in.AgentID); err != nil {
			return projectGrantList{}, err
		}
		items, err := service.listProjectGrants(ctx, a, in.AgentID)
		return projectGrantList{Items: items}, err
	})
	write := func(enabled bool) func(context.Context, Actor, mcpProjectGrant) (storage.AgentProjectGrant, error) {
		return func(ctx context.Context, a Actor, in mcpProjectGrant) (storage.AgentProjectGrant, error) {
			if err := validateProjectGrantActor(a, in.AgentID); err != nil {
				return storage.AgentProjectGrant{}, err
			}
			if err := projectAccess(a, in.Project); err != nil {
				return storage.AgentProjectGrant{}, err
			}
			return applyProjectGrant(ctx, service, a, in.AgentID, in.Project, in.projectGrantInput, enabled)
		}
	}
	tool(r, ownerTool, "admin_put_project_grant", "Add or replace a project grant at its expected version.", write(true))
	tool(r, ownerTool, "admin_revoke_project_grant", "Revoke a secondary project grant at its expected version.", write(false))
}
