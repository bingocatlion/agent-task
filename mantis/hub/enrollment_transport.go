// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"net/http"
)

type directEnrollmentService interface {
	CreateEnrollment(context.Context, Actor, AgentInput) (EnrollCode, error)
	Enroll(context.Context, EnrollInput) (IssuedAgent, error)
}

type enrollmentService interface {
	directEnrollmentService
	CreateApprovalEnrollment(context.Context, Actor, AgentInput) (EnrollCode, error)
	BeginRegistration(context.Context, BeginRegistrationInput) (RegistrationReference, error)
	ListRegistrations(context.Context, Actor, string) ([]AgentRegistration, error)
	DecideRegistration(context.Context, Actor, string, string, RegistrationDecision) (AgentRegistration, error)
	ClaimRegistration(context.Context, ClaimRegistrationInput) (IssuedAgent, error)
}

func registerDirectEnrollmentRoutes(public, private *http.ServeMux, service directEnrollmentService) {
	public.HandleFunc("POST "+APIPrefix+"/agents/enroll", limitedAction(registrationBodyLimit, func(ctx context.Context, _ Actor, in EnrollInput) (IssuedAgent, error) {
		return service.Enroll(ctx, in)
	}))
	private.HandleFunc("POST "+APIPrefix+"/agents/enrollment", action(service.CreateEnrollment))
}

// registerEnrollmentRoutes keeps proof-based requests outside the Bearer gate
// and registers all issuance and approval commands on the authenticated mux.
func registerEnrollmentRoutes(public, private *http.ServeMux, service enrollmentService) {
	registerDirectEnrollmentRoutes(public, private, service)
	public.HandleFunc("POST "+APIPrefix+"/agents/registrations", limitedAction(registrationBodyLimit, func(ctx context.Context, _ Actor, in BeginRegistrationInput) (RegistrationReference, error) {
		return service.BeginRegistration(ctx, in)
	}))
	public.HandleFunc("POST "+APIPrefix+"/agents/registrations/claim", limitedAction(registrationBodyLimit, func(ctx context.Context, _ Actor, in ClaimRegistrationInput) (IssuedAgent, error) {
		return service.ClaimRegistration(ctx, in)
	}))
	private.HandleFunc("POST "+APIPrefix+"/agents/enrollment/approval", limitedAction(registrationBodyLimit, service.CreateApprovalEnrollment))
	private.HandleFunc("GET "+APIPrefix+"/projects/{project}/registrations", read(func(ctx context.Context, actor Actor, r *http.Request) ([]AgentRegistration, error) {
		return service.ListRegistrations(ctx, actor, r.PathValue("project"))
	}))
	private.HandleFunc("POST "+APIPrefix+"/projects/{project}/registrations/{id}/decision", read(func(ctx context.Context, actor Actor, r *http.Request) (AgentRegistration, error) {
		var in RegistrationDecision
		if err := decodeActionBody(r.Body, registrationBodyLimit, &in); err != nil {
			return AgentRegistration{}, err
		}
		return service.DecideRegistration(ctx, actor, r.PathValue("project"), r.PathValue("id"), in)
	}))
}
