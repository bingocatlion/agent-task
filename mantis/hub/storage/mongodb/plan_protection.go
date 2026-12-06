// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"encoding/json"

	"mantis.local/mantis/hub/storage"
)

func planDraftCommand[T any](ctx context.Context, store *Store, key storage.ProjectKey, credential, request string,
	apply func(context.Context, storage.RuntimeActor, projectState) (T, error)) (T, error) {
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	return ownerPlanCommand(ctx, store, key, credential, request, func(ctx context.Context, actor storage.RuntimeActor, project projectState) (T, error) {
		if err := store.usePlanContentKey(ctx, project.ID); err != nil {
			var empty T
			return empty, err
		}
		return apply(ctx, actor, project)
	})
}

func ownerPlanCommand[T any](ctx context.Context, store *Store, key storage.ProjectKey, credential, request string,
	apply func(context.Context, storage.RuntimeActor, projectState) (T, error),
) (T, error) {
	return runTenantMutation(ctx, store, keyForProject(key), request, func(ctx context.Context) (T, error) {
		actor, project, err := store.fenceOwnerProject(ctx, key, credential)
		if err != nil {
			var empty T
			return empty, err
		}
		return apply(ctx, actor, project)
	})
}

func runPlanCommandWithRecovery[T any](ctx context.Context, store *Store, key storage.ProjectKey, credential, requestID string,
	apply func(context.Context, storage.RuntimeActor, projectState, bool) (T, error),
) (T, error) {
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	return runOwnerPlanCommandWithRecovery(ctx, store, key, credential, requestID, func(ctx context.Context, actor storage.RuntimeActor, project projectState, replayOnly bool) (T, error) {
		if !replayOnly {
			if err := store.usePlanContentKey(ctx, project.ID); err != nil {
				var empty T
				return empty, err
			}
		}
		return apply(ctx, actor, project, replayOnly)
	})
}

// runOwnerPlanCommandWithRecovery reads original evidence after an uncertain
// commit without entering the tenant write lane again.
func runOwnerPlanCommandWithRecovery[T any](ctx context.Context, store *Store, key storage.ProjectKey, credential, requestID string,
	apply func(context.Context, storage.RuntimeActor, projectState, bool) (T, error),
) (T, error) {
	return runTenantMutationWithReceipt(ctx, store, keyForProject(key), requestID, func(ctx context.Context, replayOnly bool) (T, error) {
		actor, project, err := store.fenceOwnerProject(ctx, key, credential)
		if err != nil {
			var empty T
			return empty, err
		}
		return apply(ctx, actor, project, replayOnly)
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
