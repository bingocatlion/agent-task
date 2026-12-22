// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"strings"

	"mantis.local/mantis/hub/storage"
)

func (s *PostgresRuntime) sessionInstances() storage.RuntimeSessionInstances {
	backend, _ := s.schema.(storage.RuntimeSessionInstances)
	return backend
}

// RegisterConsoleSession is called by the server's configured account
// registrar after that registrar resolves the user's authenticated project.
func (s *PostgresRuntime) RegisterConsoleSession(ctx context.Context, ownerCredential string, in AgentInput, session InstanceRegistration) (IssuedAgent, error) {
	backend := s.sessionInstances()
	if backend == nil {
		return IssuedAgent{}, fault("STORAGE_UNAVAILABLE", "Trusted session registration is unavailable on this Hub storage engine.")
	}
	if !validOwnerKey(ownerCredential) {
		return IssuedAgent{}, fault("FORBIDDEN", "The configured tenant Owner is required for trusted session registration.")
	}
	if !validID(in.Project) || !validID(in.RequestID) || strings.TrimSpace(in.Name) == "" ||
		len(in.Name) > 128 || !storage.ValidTaskText(in.Name) || in.Scope != "write" {
		return IssuedAgent{}, fault("VALIDATION", "Supply a valid writable session registration.")
	}
	draft := storage.RuntimeAgentDraft{ProjectKey: s.projectKey(in.Project), OwnerCredential: ownerCredential,
		Credential: randomID("mt_"), ID: randomID("a_"), Name: in.Name, Scope: in.Scope}
	issued, err := backend.RegisterRuntimeSession(ctx, storage.RuntimeAgentCreation{RuntimeAgentDraft: draft, RequestID: in.RequestID},
		storage.RuntimeSessionRegistration{OwnerUserID: session.OwnerUserID, SessionID: session.SessionID,
			Source: session.Source, DefinitionID: session.DefinitionID})
	if err != nil {
		return IssuedAgent{}, err
	}
	return IssuedAgent{Actor: runtimeActor(issued.Actor, ""), Token: issued.Token, Expires: issued.Expires}, nil
}

func registerRuntimeSessionTools(r *mcpRegistry, s *PostgresRuntime) {
	backend := s.sessionInstances()
	tool(r, workerTool, "instance_heartbeat", "Report liveness for this registered instance.", func(ctx context.Context, a Actor, _ empty) (empty, error) {
		return empty{}, backend.ReportRuntimeSession(ctx, s.projectKey(a.Project), a.runtimeCredential, false)
	})
	tool(r, workerTool, "exit_instance", "Close this instance and invalidate its credential. Submit or release work first.", func(ctx context.Context, a Actor, _ empty) (empty, error) {
		return empty{}, backend.ReportRuntimeSession(ctx, s.projectKey(a.Project), a.runtimeCredential, true)
	})
}
