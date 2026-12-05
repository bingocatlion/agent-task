// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"strings"

	"mantis.local/mantis/hub/storage"
)

func (s *PostgresRuntime) linkRepository(ctx context.Context, actor Actor, in RepositoryInput) (RepositoryBinding, error) {
	if err := ownerOnly(actor); err != nil {
		return RepositoryBinding{}, err
	}
	if err := projectAccess(actor, in.Project); err != nil {
		return RepositoryBinding{}, err
	}
	if err := validateOptionalCommandRequestID(in.RequestID); err != nil {
		return RepositoryBinding{}, err
	}
	binding, err := canonicalRepositoryBinding(in)
	if err != nil {
		return RepositoryBinding{}, err
	}
	result, err := s.schema.ApplyRuntimeRepositoryLink(ctx, s.projectKey(in.Project), actor.runtimeCredential,
		storage.RepositoryLinkCommand{Binding: storage.RuntimeRepository(binding), RequestID: in.RequestID})
	return RepositoryBinding(result), err
}

func (s *PostgresRuntime) repositories(ctx context.Context, actor Actor, project, id string) ([]RepositoryBinding, error) {
	if err := projectAccess(actor, project); err != nil {
		return nil, err
	}
	rows, err := s.schema.ListRuntimeRepositories(ctx, s.projectKey(project), actor.runtimeCredential, id)
	if err != nil {
		return nil, err
	}
	out := make([]RepositoryBinding, 0, len(rows))
	for _, row := range rows {
		out = append(out, RepositoryBinding(row))
	}
	return out, nil
}

func (s *PostgresRuntime) repository(ctx context.Context, actor Actor, project, id string) (RepositoryBinding, error) {
	if !validID(id) {
		return RepositoryBinding{}, fault("VALIDATION", "A repository binding ID is required.")
	}
	bindings, err := s.repositories(ctx, actor, project, id)
	if err != nil {
		return RepositoryBinding{}, err
	}
	if len(bindings) == 0 {
		return RepositoryBinding{}, fault("NOT_FOUND", "Repository binding not found in the project.")
	}
	return bindings[0], nil
}

func (s *PostgresRuntime) importPlan(ctx context.Context, actor Actor, in ImportInput) ([]Task, error) {
	if err := ownerOnly(actor); err != nil {
		return nil, err
	}
	if err := projectAccess(actor, in.Project); err != nil {
		return nil, err
	}
	if err := validateImport(in); err != nil {
		return nil, err
	}
	rows, err := s.schema.ImportRuntimePlan(ctx, storage.RuntimePlanImport{ProjectKey: s.projectKey(in.Project), Credential: actor.runtimeCredential,
		Change: in.Change, Goal: in.Goal, RepositoryID: in.RepositoryID, Digest: strings.ToLower(in.SourceSHA256), Entries: in.Entries})
	if err != nil {
		return nil, err
	}
	out := make([]Task, 0, len(rows))
	for _, row := range rows {
		out = append(out, runtimeTask(row))
	}
	return out, nil
}

func (s *PostgresRuntime) plans(ctx context.Context, actor Actor, project, change string) ([]Plan, error) {
	if err := projectAccess(actor, project); err != nil {
		return nil, err
	}
	rows, err := s.schema.ListRuntimePlans(ctx, s.projectKey(project), actor.runtimeCredential, change)
	if err != nil {
		return nil, err
	}
	out := make([]Plan, 0, len(rows))
	for _, row := range rows {
		out = append(out, runtimePlan(row))
	}
	return out, nil
}

func (s *PostgresRuntime) getChange(ctx context.Context, actor Actor, in changeRef) (Plan, error) {
	if !validID(in.Change) {
		return Plan{}, fault("VALIDATION", "A valid change is required.")
	}
	plans, err := s.plans(ctx, actor, in.Project, in.Change)
	if err != nil {
		return Plan{}, err
	}
	if len(plans) == 0 {
		return Plan{}, fault("NOT_FOUND", "Change not found.")
	}
	return plans[0], nil
}
