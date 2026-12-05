// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"

	"mantis.local/mantis/hub/storage"
)

func (s *PostgresRuntime) enrollments() storage.RuntimeEnrollments {
	backend, _ := s.schema.(storage.RuntimeEnrollments)
	return backend
}

func (s *PostgresRuntime) registrations() storage.RuntimeRegistrations {
	backend, _ := s.schema.(storage.RuntimeRegistrations)
	return backend
}

// CreateEnrollment issues a direct invitation for an authorized team project.
func (s *PostgresRuntime) CreateEnrollment(ctx context.Context, actor Actor, in AgentInput) (EnrollCode, error) {
	return s.createEnrollment(ctx, actor, in, false)
}

// CreateApprovalEnrollment issues an invitation that requires an Owner decision.
func (s *PostgresRuntime) CreateApprovalEnrollment(ctx context.Context, actor Actor, in AgentInput) (EnrollCode, error) {
	return s.createEnrollment(ctx, actor, in, true)
}

func (s *PostgresRuntime) createEnrollment(ctx context.Context, actor Actor, in AgentInput, approval bool) (EnrollCode, error) {
	if err := registrationOwner(actor, in.Project); err != nil {
		return EnrollCode{}, err
	}
	scope, err := agentScope(in.Scope)
	if err != nil {
		return EnrollCode{}, err
	}
	if err := validateOptionalCommandRequestID(in.RequestID); err != nil {
		return EnrollCode{}, err
	}
	return s.enrollments().CreateRuntimeEnrollmentWithReceipt(ctx, storage.RuntimeEnrollmentIssuance{RuntimeEnrollmentDraft: storage.RuntimeEnrollmentDraft{
		ProjectKey: s.projectKey(in.Project), OwnerCredential: actor.runtimeCredential, Scope: scope, Code: randomID("enroll_"), Approval: approval,
	}, RequestID: in.RequestID})
}

// Enroll directly activates an invitation that has no approval requirement.
func (s *PostgresRuntime) Enroll(ctx context.Context, in EnrollInput) (IssuedAgent, error) {
	if !validOwnerKey(in.Code) {
		return IssuedAgent{}, fault("UNAUTHORIZED", "Enrollment code is invalid or already used.")
	}
	if !validRegistrationName(in.Name) {
		return IssuedAgent{}, fault("VALIDATION", "An Agent name is required.")
	}
	token := randomID("mt_")
	use := storage.RuntimeEnrollmentUse{Tenant: s.tenant, ID: randomID("a_"), Name: in.Name, Code: in.Code, Proof: in.Proof, Credential: token}
	if in.RequestID != "" || in.Proof != "" {
		if err := validateDirectEnrollmentRecovery(in); err != nil {
			return IssuedAgent{}, err
		}
		out, err := s.enrollments().EnrollRuntimeAgentWithReceipt(ctx, storage.RuntimeDirectEnrollment{RuntimeEnrollmentUse: use, RequestID: in.RequestID})
		if err != nil {
			return IssuedAgent{}, err
		}
		return IssuedAgent{Actor: runtimeActor(out.Actor, ""), Token: out.Token, Expires: out.Expires}, nil
	}
	actor, expires, err := s.enrollments().EnrollRuntimeAgent(ctx, use)
	if err != nil {
		return IssuedAgent{}, err
	}
	return IssuedAgent{Actor: runtimeActor(actor, ""), Token: token, Expires: expires}, nil
}

// BeginRegistration returns only the reserved identity for an approval invitation.
func (s *PostgresRuntime) BeginRegistration(ctx context.Context, in BeginRegistrationInput) (RegistrationReference, error) {
	if err := validateRegistrationInput(in); err != nil {
		return RegistrationReference{}, err
	}
	return s.registrations().BeginRuntimeRegistration(ctx, storage.RuntimeRegistrationSubmission{
		RuntimeEnrollmentUse: storage.RuntimeEnrollmentUse{
			Tenant: s.tenant, ID: randomID("a_"), Name: in.Name, Code: in.Code, Proof: in.Proof,
		},
		RequestID: in.RequestID,
	})
}

// ListRegistrations lists team applications under the current tenant and project.
func (s *PostgresRuntime) ListRegistrations(ctx context.Context, actor Actor, project string) ([]AgentRegistration, error) {
	if err := registrationOwner(actor, project); err != nil {
		return nil, err
	}
	records, err := s.registrations().ListRuntimeRegistrations(ctx, s.projectKey(project), actor.runtimeCredential)
	out := make([]AgentRegistration, 0, len(records))
	for _, record := range records {
		out = append(out, runtimeRegistration(record))
	}
	return out, err
}

// DecideRegistration records an Owner decision on an unexpired application.
func (s *PostgresRuntime) DecideRegistration(ctx context.Context, actor Actor, project, id string, in RegistrationDecision) (AgentRegistration, error) {
	if err := registrationOwner(actor, project); err != nil {
		return AgentRegistration{}, err
	}
	command, err := registrationDecisionCommand(id, in)
	if err != nil {
		return AgentRegistration{}, err
	}
	record, err := s.registrations().DecideRuntimeRegistration(ctx, s.projectKey(project), actor.runtimeCredential, command)
	return runtimeRegistration(record), err
}

// ClaimRegistration activates an approved identity using the original proof.
func (s *PostgresRuntime) ClaimRegistration(ctx context.Context, in ClaimRegistrationInput) (IssuedAgent, error) {
	if err := validateRegistrationClaim(in); err != nil {
		return IssuedAgent{}, err
	}
	result, err := s.registrations().ClaimRuntimeRegistration(ctx, storage.RuntimeRegistrationClaim{
		Tenant: s.tenant, ID: in.ID, Proof: in.Proof, Credential: randomID("mt_"), RequestID: in.RequestID,
	})
	if err != nil {
		return IssuedAgent{}, err
	}
	return IssuedAgent{Actor: runtimeActor(result.Actor, ""), Token: result.Token, Expires: result.Expires}, nil
}

// ExpireRegistrations runs one bounded expiry pass for this runtime's tenant.
func (s *PostgresRuntime) ExpireRegistrations(ctx context.Context) (int64, error) {
	backend := s.registrations()
	if backend == nil {
		return 0, nil
	}
	return backend.ExpireRuntimeRegistrations(ctx, s.tenant)
}
