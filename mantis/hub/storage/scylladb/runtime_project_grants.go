// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"errors"
	"math"
	"slices"

	"mantis.local/mantis/hub/storage"
)

var _ storage.RuntimeProjectGrantManagement = (*TenantStore)(nil)

// ListRuntimeProjectGrants includes disabled grants and their versions for Owner review.
func (s *TenantStore) ListRuntimeProjectGrants(ctx context.Context, in storage.RuntimeCredentialChange) (_ []storage.AgentProjectGrant, resultErr error) {
	if !validCredentialIdentity(in) {
		return nil, runtimeFault("VALIDATION", "Supply a valid Agent.")
	}
	view, err := s.OpenSnapshot(ctx, in.Tenant)
	if err != nil {
		return nil, err
	}
	defer view.finishSnapshotRead(ctx, &resultErr)
	view.verifiedNodes = make(map[string]treeNode)
	agent, err := credentialIdentity(ctx, view, in)
	if err != nil {
		return nil, err
	}
	projects, err := readProjectDirectory(ctx, view)
	if err != nil {
		return nil, err
	}
	if _, found := slices.BinarySearch(projects, agent.Home); !found {
		return nil, ErrNodeIntegrity
	}
	keys := make([]string, len(projects))
	for i, id := range projects {
		keys[i] = grantKey(id, in.AgentID)
	}
	if err := view.prefetchKeys(ctx, keys); err != nil {
		return nil, err
	}
	items := []storage.AgentProjectGrant{}
	for i, key := range keys {
		grant, found, err := record[runtimeGrant](ctx, view, key)
		if err != nil {
			return nil, err
		}
		home := projects[i] == agent.Home
		if !found && !home {
			continue
		}
		if !found || grant.Project != projects[i] || grant.Primary != home || (home && !grant.Enabled) ||
			!validScope(grant.Scope) || grant.Version < 1 || grant.CredentialEpoch < 1 || grant.CredentialEpoch > grant.Version {
			return nil, ErrNodeIntegrity
		}
		items = append(items, grant.AgentProjectGrant)
	}
	return items, nil
}

func (tx *runtimeMutation) expireProjectCredentials(ctx context.Context, in storage.RuntimeCredentialChange, generation int64) error {
	at := tx.snapshot.observedTime()
	for ; generation > 0; generation-- {
		key, token, err := credentialGeneration(ctx, tx.snapshot, in.AgentID, generation)
		if err != nil {
			return err
		}
		if key != "" && token.Project == in.Project {
			if err := tx.stageCredentialRevocation(key, token, at); err != nil {
				return err
			}
		}
	}
	return nil
}

func (tx *runtimeMutation) dropProjectRefGrants(ctx context.Context, in storage.RuntimeCredentialChange, project runtimeProject) error {
	key := storage.ProjectKey{Tenant: in.Tenant, Project: project.ID}
	for _, repo := range project.Repositories {
		ref := storage.RuntimeRepositoryRef{ProjectKey: key, RepositoryID: repo}
		policy, err := readRuntimeRefPolicyRecord(ctx, tx.snapshot, ref)
		if err != nil {
			return err
		}
		index, found := slices.BinarySearch(policy.Agents, in.AgentID)
		if !found {
			continue
		}
		if _, err := readRuntimeRefGrant(ctx, tx.snapshot, ref, in.AgentID); err != nil {
			return err
		}
		if policy.Version == math.MaxInt64 {
			return errors.New("ScyllaDB repository ref policy version is exhausted")
		}
		policy.Version++
		policy.Agents = slices.Delete(policy.Agents, index, index+1)
		tx.changes = append(tx.changes, Mutation{Key: refGrantKey(ref, in.AgentID), Delete: true})
		if err := tx.put(refPolicyKey(ref), policy); err != nil {
			return err
		}
	}
	return nil
}
