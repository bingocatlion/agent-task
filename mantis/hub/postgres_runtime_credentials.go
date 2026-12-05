// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"net/http"

	"mantis.local/mantis/hub/storage"
)

// registerCredentialRoutes preserves immediate rotation and adds explicit lifetime controls.
func (s *PostgresRuntime) registerCredentialRoutes(rest *http.ServeMux) {
	rest.HandleFunc("POST "+APIPrefix+"/agents/{id}/rotate", read(func(ctx context.Context, actor Actor, r *http.Request) (AgentCredentialStatus, error) {
		return s.rotateRuntimeCredential(ctx, actor, r.PathValue("id"), RotateCredentialInput{RequestID: r.URL.Query().Get("request_id")})
	}))
	registerAgentCredentialRoutes(rest, s.rotateRuntimeCredential, s.renewRuntimeCredential)
}

func (s *PostgresRuntime) independentCredentials() storage.RuntimeIndependentCredentials {
	backend, _ := s.schema.(storage.RuntimeIndependentCredentials)
	return backend
}

func (s *PostgresRuntime) primaryCredentials() storage.RuntimePrimaryCredentials {
	backend, _ := s.schema.(storage.RuntimePrimaryCredentials)
	return backend
}

func (s *PostgresRuntime) IssueCredential(ctx context.Context, actor Actor, id string, input IssueCredentialInput) (AgentCredentialStatus, error) {
	change, err := s.credentialChange(actor, id, input.LifetimeSeconds)
	if err != nil {
		return AgentCredentialStatus{}, err
	}
	change.Label, err = credentialLabel(input.Label)
	if err != nil {
		return AgentCredentialStatus{}, err
	}
	change.Channel, err = credentialChannel(input.Channel)
	if err != nil {
		return AgentCredentialStatus{}, err
	}
	change.PermissionPolicy, err = encodeCredentialPolicy(input.Permissions, change.Channel)
	if err != nil {
		return AgentCredentialStatus{}, err
	}
	if input.Project != "" && !validID(input.Project) {
		return AgentCredentialStatus{}, fault("VALIDATION", "Supply a valid credential project.")
	}
	change.Project, change.RequestID = input.Project, input.RequestID
	change.NewCredential = randomID("mt_")
	result, err := s.independentCredentials().IssueRuntimeCredential(ctx, change)
	if err != nil {
		return AgentCredentialStatus{}, err
	}
	return issuedCredentialStatus(result, change.Label, change.Channel), nil
}

func (s *PostgresRuntime) ListCredentials(ctx context.Context, actor Actor, id string, before int64) (AgentCredentialPage, error) {
	change, err := s.credentialChange(actor, id, 0)
	if err != nil {
		return AgentCredentialPage{}, err
	}
	if before < 0 {
		return AgentCredentialPage{}, fault("VALIDATION", "Supply a valid credential generation cursor.")
	}
	items, err := s.independentCredentials().ListRuntimeCredentials(ctx, change, before)
	return credentialPage(items), err
}

func (s *PostgresRuntime) RevokeCredential(ctx context.Context, actor Actor, id, tokenID string) error {
	return s.revokeCredential(ctx, actor, id, tokenID, "")
}

func (s *PostgresRuntime) revokeCredential(ctx context.Context, actor Actor, id, tokenID, requestID string) error {
	change, err := s.credentialChange(actor, id, 0)
	if err != nil {
		return err
	}
	if !validID(tokenID) {
		return fault("VALIDATION", "Supply a valid credential ID.")
	}
	if err := validateOptionalCommandRequestID(requestID); err != nil {
		return err
	}
	change.TokenID, change.RequestID = tokenID, requestID
	return s.independentCredentials().RevokeRuntimeCredential(ctx, change)
}

func (s *PostgresRuntime) revokeAgent(ctx context.Context, actor Actor, id, requestID string) error {
	if err := ownerOnly(actor); err != nil {
		return err
	}
	if err := validateOptionalCommandRequestID(requestID); err != nil {
		return err
	}
	return s.schema.DeactivateRuntimeAgent(ctx, storage.RuntimeAgentDeactivation{
		Tenant: s.tenant, AgentID: id, OwnerCredential: actor.runtimeCredential, RequestID: requestID,
	})
}

// rotateRuntimeCredential validates the allowed overlap and generates one replacement.
func (s *PostgresRuntime) rotateRuntimeCredential(ctx context.Context, actor Actor, id string, input RotateCredentialInput) (AgentCredentialStatus, error) {
	change, err := s.credentialChange(actor, id, input.LifetimeSeconds)
	if err != nil {
		return AgentCredentialStatus{}, err
	}
	change.Grace, err = credentialGrace(input.GraceSeconds, change.Lifetime)
	if err != nil {
		return AgentCredentialStatus{}, err
	}
	change.RequestID = input.RequestID
	change.NewCredential = randomID("mt_")
	result, err := s.primaryCredentials().RotateRuntimeAgent(ctx, change)
	if err != nil {
		return AgentCredentialStatus{}, err
	}
	return credentialStatus(result.RuntimeCredentialMetadata, result.Token), nil
}

func (s *PostgresRuntime) renewRuntimeCredential(ctx context.Context, actor Actor, id string, input RenewCredentialInput) (AgentCredentialStatus, error) {
	change, err := s.credentialChange(actor, id, input.LifetimeSeconds)
	if err != nil {
		return AgentCredentialStatus{}, err
	}
	change.RequestID = input.RequestID
	result, err := s.primaryCredentials().RenewRuntimeAgent(ctx, change)
	return credentialStatus(result, ""), err
}

// credentialChange validates the target and bounds the requested lifetime before conversion.
func (s *PostgresRuntime) credentialChange(actor Actor, id string, seconds int64) (storage.RuntimeCredentialChange, error) {
	lifetime, err := credentialLifetime(actor, id, seconds)
	if err != nil {
		return storage.RuntimeCredentialChange{}, err
	}
	return storage.RuntimeCredentialChange{Tenant: s.tenant, AgentID: id, OwnerCredential: actor.runtimeCredential, Lifetime: lifetime}, nil
}

// credentialStatus includes a raw token only when a new one was issued successfully.
func credentialStatus(in storage.RuntimeCredentialMetadata, token string) AgentCredentialStatus {
	return AgentCredentialStatus{Actor: runtimeActor(in.Actor, ""), Token: token, TokenID: in.TokenID,
		Generation: in.Generation, Expires: in.Expires.UTC(), PreviousExpiresAt: in.PreviousExpiresAt}
}
