// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"encoding/json"
	"errors"

	"mantis.local/mantis/hub/storage"
)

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
// commit or a subsequent freeze, without entering the tenant write lane again.
func runOwnerPlanCommandWithRecovery[T any](ctx context.Context, store *Store, key storage.ProjectKey, credential, requestID string,
	apply func(context.Context, storage.RuntimeActor, projectState, bool) (T, error),
) (T, error) {
	execute := func(ctx context.Context, replayOnly bool) (T, error) {
		actor, project, err := store.fenceOwnerProject(ctx, key, credential)
		if err != nil {
			var empty T
			return empty, err
		}
		return apply(ctx, actor, project, replayOnly)
	}
	out, err := runTenantMutationWithReceipt(ctx, store, keyForProject(key), requestID, execute)
	var frozen *storage.TaskClaimError
	if requestID == "" || ctx.Err() != nil || !errors.As(err, &frozen) || frozen.Code != "STORAGE_FROZEN" {
		return out, err
	}
	return readTenantMutationReceipt(ctx, store, out, err, frozen.Code, func(ctx context.Context) (T, error) {
		return execute(ctx, true)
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
