// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"errors"
	"maps"
	"math"
	"slices"

	"mantis.local/mantis/hub/storage"
)

const (
	refPolicyFamily = "repository-ref-policy"
	refGrantFamily  = "repository-ref-grant"
)

type runtimeRefPolicyRecord struct {
	Version int64
	Mode    string
	Agents  []string
}

func refPolicyKey(ref storage.RuntimeRepositoryRef) string {
	return refPolicyFamily + "/" + ref.Project + "/" + ref.RepositoryID
}

func refGrantKey(ref storage.RuntimeRepositoryRef, agent string) string {
	return refGrantFamily + "/" + ref.Project + "/" + ref.RepositoryID + "/" + agent
}

// ReadRuntimeRefPolicy returns the full repository ref policy to the Owner.
func (s *TenantStore) ReadRuntimeRefPolicy(ctx context.Context, ref storage.RuntimeRepositoryRef, credential string) (_ storage.RuntimeRefPolicy, resultErr error) {
	snap, actor, err := s.openRuntimeRepositoryRead(ctx, ref, credential)
	if err != nil {
		return storage.RuntimeRefPolicy{}, err
	}
	defer snap.finishSnapshotRead(ctx, &resultErr)
	if !actor.Owner {
		return storage.RuntimeRefPolicy{}, runtimeFault("FORBIDDEN", "Owner permission is required.")
	}
	if err := requireRuntimeRepository(ctx, snap, ref); err != nil {
		return storage.RuntimeRefPolicy{}, err
	}
	header, err := readRuntimeRefPolicyRecord(ctx, snap, ref)
	if err != nil {
		return storage.RuntimeRefPolicy{}, err
	}
	out := storage.RuntimeRefPolicy{Version: header.Version, Mode: header.Mode, Grants: make(map[string][]string, len(header.Agents))}
	for _, agent := range header.Agents {
		names, err := readRuntimeRefGrant(ctx, snap, ref, agent)
		if err != nil {
			return storage.RuntimeRefPolicy{}, err
		}
		out.Grants[agent] = names
	}
	return out, nil
}

func (s *TenantStore) ReplaceRuntimeRefPolicy(ctx context.Context, ref storage.RuntimeRepositoryRef, credential string, policy storage.RuntimeRefPolicy) (storage.RuntimeRefPolicy, error) {
	return s.ApplyRuntimeRefPolicy(ctx, ref, credential, storage.RefPolicyCommand{Policy: policy})
}

// ApplyRuntimeRefPolicy publishes the replacement, its audit event and any receipt in one root.
func (s *TenantStore) ApplyRuntimeRefPolicy(ctx context.Context, ref storage.RuntimeRepositoryRef, credential string, command storage.RefPolicyCommand) (storage.RuntimeRefPolicy, error) {
	var empty storage.RuntimeRefPolicy
	if !validRuntimeRepositoryRef(ref) {
		return empty, runtimeFault("VALIDATION", "Supply a valid project and repository binding ID.")
	}
	fingerprint, err := command.Fingerprint(ref.RepositoryID)
	if err != nil {
		return empty, err
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	key := command.ReceiptKey(ref.Project)
	policy := command.Policy
	out, err := runRuntimeReceiptCommand(ctx, s, ref.Tenant, command.RequestID, func(tx *runtimeMutation, receipts storage.ReceiptWriter) (storage.RuntimeRefPolicy, error) {
		project, err := ownerProject(ctx, tx.snapshot, ref.ProjectKey, credential)
		if err != nil {
			return empty, err
		}
		if err := requireRuntimeRepository(ctx, tx.snapshot, ref); err != nil {
			return empty, err
		}
		saved, found, err := storage.FindRefPolicyReceipt(ctx, receipts, key, ref.RepositoryID, fingerprint)
		if err != nil || found {
			return saved, err
		}
		current, err := readRuntimeRefPolicyRecord(ctx, tx.snapshot, ref)
		if err != nil {
			return empty, err
		}
		if current.Version != policy.Version {
			return empty, runtimeFault("VERSION_CONFLICT", "Repository ref policy changed. Inspect it before replacing grants.")
		}
		if policy.Version == math.MaxInt64 {
			return empty, errors.New("ScyllaDB repository ref policy version is exhausted")
		}
		next, err := tx.replaceRuntimeRefGrants(ctx, ref, current, policy)
		if err != nil {
			return empty, err
		}
		if err := tx.event(&project, storage.RuntimeProjectEvent{Kind: "repository.refs.permission", Status: next.Mode,
			Actor: runtimeOwner, At: tx.snapshot.observedTime()}); err != nil {
			return empty, err
		}
		if err := storage.SaveRefPolicyReceipt(ctx, receipts, key, ref.RepositoryID, fingerprint, next); err != nil {
			return empty, err
		}
		return next, tx.put("project/"+project.ID, project)
	})
	if errors.Is(err, ErrCommitUnknown) {
		if command.RequestID != "" {
			return empty, runtimeFault("COMMIT_UNKNOWN", "Retry the same ref policy with its original request ID.")
		}
		return empty, runtimeFault("COMMIT_UNKNOWN", "Read the current repository ref policy before replacing it again.")
	}
	return out, err
}

func (tx *runtimeMutation) replaceRuntimeRefGrants(ctx context.Context, ref storage.RuntimeRepositoryRef, current runtimeRefPolicyRecord,
	policy storage.RuntimeRefPolicy) (storage.RuntimeRefPolicy, error) {
	agents := slices.Sorted(maps.Keys(policy.Grants))
	next := storage.RuntimeRefPolicy{Version: policy.Version + 1, Mode: policy.Mode, Grants: make(map[string][]string, len(agents))}
	for _, agent := range agents {
		grant, found, err := record[runtimeGrant](ctx, tx.snapshot, grantKey(ref.Project, agent))
		if err != nil {
			return storage.RuntimeRefPolicy{}, err
		}
		if !found || !grant.Enabled || grant.Project != ref.Project || !validScope(grant.Scope) {
			return storage.RuntimeRefPolicy{}, runtimeFault("VALIDATION", "Ref grants must refer to Agents in this project.")
		}
		names := slices.Clone(policy.Grants[agent])
		slices.Sort(names)
		if err := tx.put(refGrantKey(ref, agent), names); err != nil {
			return storage.RuntimeRefPolicy{}, err
		}
		next.Grants[agent] = names
	}
	for _, agent := range current.Agents {
		if _, retained := next.Grants[agent]; !retained {
			tx.changes = append(tx.changes, Mutation{Key: refGrantKey(ref, agent), Delete: true})
		}
	}
	return next, tx.put(refPolicyKey(ref), runtimeRefPolicyRecord{Version: next.Version, Mode: next.Mode, Agents: agents})
}

func readRuntimeRefPolicyRecord(ctx context.Context, snap Snapshot, ref storage.RuntimeRepositoryRef) (runtimeRefPolicyRecord, error) {
	policy, found, err := record[runtimeRefPolicyRecord](ctx, snap, refPolicyKey(ref))
	if err != nil {
		return runtimeRefPolicyRecord{}, err
	}
	if !found {
		return runtimeRefPolicyRecord{Mode: "project"}, nil
	}
	if !validStoredRefPolicy(policy) {
		return runtimeRefPolicyRecord{}, ErrNodeIntegrity
	}
	return policy, nil
}

func validStoredRefPolicy(policy runtimeRefPolicyRecord) bool {
	if policy.Version < 1 || (policy.Mode != "restricted" && (policy.Mode != "project" || len(policy.Agents) != 0)) {
		return false
	}
	for i, agent := range policy.Agents {
		if !storage.ValidRuntimeIdentifier(agent) || (i > 0 && policy.Agents[i-1] >= agent) {
			return false
		}
	}
	return true
}

func readRuntimeRefGrant(ctx context.Context, snap Snapshot, ref storage.RuntimeRepositoryRef, agent string) ([]string, error) {
	names, found, err := record[[]string](ctx, snap, refGrantKey(ref, agent))
	if err != nil {
		return nil, err
	}
	if !found || !validStoredRefGrant(names) {
		return nil, ErrNodeIntegrity
	}
	return names, nil
}

func validStoredRefGrant(names []string) bool {
	if len(names) == 0 {
		return false
	}
	for i, name := range names {
		if !storage.ValidRepositoryBranch(name) || (i > 0 && names[i-1] >= name) {
			return false
		}
	}
	return true
}

type runtimeRefAccess struct {
	restricted bool
	branches   []string
}

func (a runtimeRefAccess) allows(branch string) bool {
	_, found := slices.BinarySearch(a.branches, branch)
	return !a.restricted || found
}

func readRuntimeRefAccess(ctx context.Context, snap Snapshot, ref storage.RuntimeRepositoryRef, actor storage.RuntimeActor) (runtimeRefAccess, error) {
	if actor.Owner {
		return runtimeRefAccess{}, nil
	}
	header, err := readRuntimeRefPolicyRecord(ctx, snap, ref)
	if err != nil || header.Mode == "project" {
		return runtimeRefAccess{}, err
	}
	out := runtimeRefAccess{restricted: true}
	if _, granted := slices.BinarySearch(header.Agents, actor.ID); granted {
		out.branches, err = readRuntimeRefGrant(ctx, snap, ref, actor.ID)
	}
	return out, err
}
