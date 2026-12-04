// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"encoding/json"

	"mantis.local/mantis/hub/storage"
)

func planDraftCommand[T any](ctx context.Context, store *Store, key storage.ProjectKey, credential, request string,
	apply func(context.Context, storage.RuntimeActor, projectState) (T, error)) (T, error) {
	var empty T
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	return runTenantMutation(ctx, store, keyForProject(key), request, func(ctx context.Context) (T, error) {
		actor, project, err := store.fenceOwnerProject(ctx, key, credential)
		if err != nil {
			return empty, err
		}
		if err := store.usePlanContentKey(ctx, project.ID); err != nil {
			return empty, err
		}
		return apply(ctx, actor, project)
	})
}

func (s *Store) usePlanContentKey(ctx context.Context, project projectID) error {
	if s.contentKeys == nil {
		return fault("VALIDATION", "MongoDB plan storage requires an explicit shared content keyring.")
	}
	return s.verifyProjectContentKey(ctx, planContentKeyCollection, planContentNamespace(project), project, s.contentKeys.ActiveID(), true)
}

func planContentNamespace(project projectID) string {
	return "mantis-mongodb-plan/v1:" + project.Tenant
}

func planContentBinding(id planResourceID, kind, part string) ([]byte, error) {
	fields := []string{kind, id.Plan.Change, id.Reference}
	if part != "" {
		fields = append(fields, part)
	}
	return json.Marshal(fields)
}

func (s *Store) sealPlanBytes(id planResourceID, kind, part string, raw []byte) ([]byte, error) {
	binding, err := planContentBinding(id, kind, part)
	if err != nil {
		return nil, err
	}
	project := id.Plan.Scope
	return s.contentKeys.Seal(planContentNamespace(project), project.Project, binding, raw)
}

func (s *Store) openPlanBytes(id planResourceID, kind, part string, sealed []byte) ([]byte, error) {
	binding, err := planContentBinding(id, kind, part)
	if err != nil {
		return nil, err
	}
	project := id.Plan.Scope
	return s.contentKeys.Open(planContentNamespace(project), project.Project, binding, sealed)
}
