// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"database/sql"
	"errors"
	"net/http"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/sqlite"
)

type projectGrantInput struct {
	Scope           string `json:"scope,omitempty"`
	Reviewer        bool   `json:"reviewer,omitempty"`
	ExpectedVersion *int64 `json:"expected_version"`
	RequestID       string `json:"request_id,omitempty"`
}

type projectGrantList struct {
	Items []storage.AgentProjectGrant `json:"items"`
}

type agentProjectGrants interface {
	listProjectGrants(context.Context, Actor, string) ([]storage.AgentProjectGrant, error)
	putProjectGrant(context.Context, Actor, storage.ProjectGrantCommand) (storage.AgentProjectGrant, error)
}

func registerProjectGrantRoutes(rest *http.ServeMux, service agentProjectGrants) {
	const base = APIPrefix + "/agents/{id}/project-grants"
	rest.HandleFunc("GET "+base, read(func(ctx context.Context, actor Actor, r *http.Request) (projectGrantList, error) {
		id := r.PathValue("id")
		if err := validateProjectGrantActor(actor, id); err != nil {
			return projectGrantList{}, err
		}
		items, err := service.listProjectGrants(ctx, actor, id)
		return projectGrantList{Items: items}, err
	}))
	path := base + "/{project}"
	write := read(func(ctx context.Context, actor Actor, r *http.Request) (storage.AgentProjectGrant, error) {
		return writeProjectGrant(ctx, service, actor, r)
	})
	rest.HandleFunc("PUT "+path, write)
	rest.HandleFunc("DELETE "+path, write)
}

func validateProjectGrantActor(actor Actor, id string) error {
	if err := ownerOnly(actor); err != nil {
		return err
	}
	if !validID(id) {
		return fault("VALIDATION", "Supply a valid Agent ID.")
	}
	return nil
}

func writeProjectGrant(ctx context.Context, service agentProjectGrants, actor Actor, r *http.Request) (storage.AgentProjectGrant, error) {
	id, project := r.PathValue("id"), r.PathValue("project")
	if err := validateProjectGrantActor(actor, id); err != nil {
		return storage.AgentProjectGrant{}, err
	}
	if err := projectAccess(actor, project); err != nil {
		return storage.AgentProjectGrant{}, err
	}
	var input projectGrantInput
	if err := decodeActionBody(r.Body, registrationBodyLimit, &input); err != nil {
		return storage.AgentProjectGrant{}, err
	}
	return applyProjectGrant(ctx, service, actor, id, project, input, r.Method == http.MethodPut)
}

func applyProjectGrant(ctx context.Context, service agentProjectGrants, actor Actor, id, project string, input projectGrantInput, enabled bool) (storage.AgentProjectGrant, error) {
	if input.ExpectedVersion == nil || *input.ExpectedVersion < 0 {
		return storage.AgentProjectGrant{}, fault("VALIDATION", "Supply the expected project grant version.")
	}
	if enabled && (input.Scope != "read" && input.Scope != "write" && input.Scope != "admin" ||
		input.Reviewer && input.Scope != "read") {
		return storage.AgentProjectGrant{}, fault("VALIDATION", "Use read, write, or admin scope. Reviewer requires read scope.")
	}
	if err := validateOptionalCommandRequestID(input.RequestID); err != nil {
		return storage.AgentProjectGrant{}, err
	}
	grant := storage.AgentProjectGrant{Project: project, Scope: input.Scope, Reviewer: input.Reviewer, Enabled: enabled}
	return service.putProjectGrant(ctx, actor, storage.ProjectGrantCommand{
		AgentID: id, Grant: grant, ExpectedVersion: *input.ExpectedVersion, RequestID: input.RequestID,
	})
}

func (s *PostgresRuntime) listProjectGrants(ctx context.Context, actor Actor, id string) ([]storage.AgentProjectGrant, error) {
	change, err := s.credentialChange(actor, id, 0)
	if err != nil {
		return nil, err
	}
	return s.projectGrants().ListRuntimeProjectGrants(ctx, change)
}

func (s *PostgresRuntime) putProjectGrant(ctx context.Context, actor Actor, cmd storage.ProjectGrantCommand) (storage.AgentProjectGrant, error) {
	change, err := s.credentialChange(actor, cmd.AgentID, 0)
	if err != nil {
		return storage.AgentProjectGrant{}, err
	}
	change.Project, change.RequestID = cmd.Grant.Project, cmd.RequestID
	return s.projectGrants().PutRuntimeProjectGrant(ctx, change, cmd.Grant, cmd.ExpectedVersion)
}

func (s *PostgresRuntime) projectGrants() storage.RuntimeProjectGrantManagement {
	backend, _ := s.schema.(storage.RuntimeProjectGrantManagement)
	return backend
}

func (s *Store) listProjectGrants(ctx context.Context, actor Actor, id string) ([]storage.AgentProjectGrant, error) {
	return authorizedRead(ctx, s, actor, func(tx *sql.Tx) ([]storage.AgentProjectGrant, error) {
		if _, err := currentAgentCredential(ctx, tx, id); err != nil {
			return nil, err
		}
		return sqlite.ListAgentProjectGrants(ctx, tx, id)
	})
}

func (s *Store) putProjectGrant(ctx context.Context, actor Actor, cmd storage.ProjectGrantCommand) (storage.AgentProjectGrant, error) {
	if err := validateProjectGrantActor(actor, cmd.AgentID); err != nil {
		return storage.AgentProjectGrant{}, err
	}
	return runKeyedReceiptCommand(ctx, s, actor, cmd.RequestID, func(tx *sql.Tx, receipts storage.ReceiptWriter) (storage.AgentProjectGrant, error) {
		if err := requireProject(ctx, tx, cmd.Grant.Project); err != nil {
			return storage.AgentProjectGrant{}, err
		}
		return cmd.Record(ctx, receipts, func() (storage.AgentProjectGrant, error) {
			return s.changeProjectGrant(ctx, tx, cmd)
		})
	})
}

func (s *Store) changeProjectGrant(ctx context.Context, tx *sql.Tx, cmd storage.ProjectGrantCommand) (storage.AgentProjectGrant, error) {
	id, input, expected := cmd.AgentID, cmd.Grant, cmd.ExpectedVersion
	if _, err := currentAgentCredential(ctx, tx, id); err != nil {
		return storage.AgentProjectGrant{}, err
	}
	current, err := sqlite.ReadAgentProjectGrant(ctx, tx, id, input.Project)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return current, err
	}
	if current.Version != expected {
		return current, fault("CONFLICT", "The project grant changed. Reload it before updating.")
	}
	if current.Primary && !input.Enabled {
		return current, fault("CONFLICT", "Use Agent deactivation to revoke the primary project.")
	}
	if !input.Enabled {
		if current.Version == 0 {
			return current, fault("NOT_FOUND", "Project grant not found.")
		}
		input.Scope, input.Reviewer = current.Scope, current.Reviewer
	}
	input.Primary, input.Version = current.Primary, current.Version
	if input == current {
		return current, nil
	}
	input.Version++
	if err := sqlite.StoreAgentProjectGrant(ctx, tx, id, input); err != nil {
		return input, err
	}
	now := s.now().UnixMilli()
	if err := sqlite.FenceAgentProjectGrant(ctx, tx, id, input, now); err != nil {
		return input, err
	}
	if !input.Enabled {
		return input, event(ctx, tx, input.Project, "", id, "agent_project_grant_revoked", "disabled", now)
	}
	return input, event(ctx, tx, input.Project, "", id, "agent_project_grant_updated", "active", now)
}
