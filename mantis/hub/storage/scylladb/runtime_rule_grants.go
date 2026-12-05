// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"cmp"
	"context"
	"fmt"
	"math"
	"slices"
	"time"

	"mantis.local/mantis/hub/storage"
)

const runtimeRuleGrantFamily = "rule-grants"

type runtimeRuleGrantBucket struct {
	storage.RuleGrantActor
	TokenID    string
	Generation int64
	Grants     []storage.RuleGrant
}

func runtimeRuleGrantKey(agent string) string { return runtimeRuleGrantFamily + "/" + agent }

func validRuleGrantActor(in storage.RuleGrantActor) bool {
	return in.AgentID != runtimeOwner && storage.ValidRuntimeIdentifier(in.AgentID) && storage.ValidRuntimeIdentifier(in.Project)
}

func validRuntimeRuleGrant(row storage.RuleGrant) bool {
	return validRuleGrantActor(row.RuleGrantActor) && storage.ValidRuntimeIdentifier(row.ResourceID) &&
		(row.Channel == storage.CredentialChannelMCP || row.Channel == storage.CredentialChannelREST) &&
		((row.Resource == storage.RuleSetResource && row.Action == storage.EditRuleDraft) ||
			(row.Resource == storage.ProjectRuleResource && row.Action == storage.EditRuleOverride && row.ResourceID == row.Project))
}

func compareRuntimeRuleGrants(a, b storage.RuleGrant) int {
	return cmp.Or(cmp.Compare(a.Resource, b.Resource), cmp.Compare(a.ResourceID, b.ResourceID),
		cmp.Compare(a.Action, b.Action), cmp.Compare(a.Channel, b.Channel))
}

func (bucket runtimeRuleGrantBucket) valid(agent string) bool {
	if bucket.AgentID != agent || !validRuleGrantActor(bucket.RuleGrantActor) ||
		!storage.ValidRuntimeIdentifier(bucket.TokenID) || bucket.Generation < 1 || len(bucket.Grants) == 0 {
		return false
	}
	for i, row := range bucket.Grants {
		if row.RuleGrantActor != bucket.RuleGrantActor || !validRuntimeRuleGrant(row) || row.Version < 1 ||
			(i > 0 && compareRuntimeRuleGrants(bucket.Grants[i-1], row) >= 0) {
			return false
		}
	}
	return true
}

func (bucket runtimeRuleGrantBucket) matches(token runtimeCredential) bool {
	return token.isPrimary() && bucket.AgentID == token.Agent && bucket.Project == token.Project &&
		bucket.TokenID == token.ID && bucket.Generation == token.Generation
}

func readRuntimeRuleGrantBucket(ctx context.Context, view Snapshot, agent string) (runtimeRuleGrantBucket, bool, error) {
	bucket, found, err := record[runtimeRuleGrantBucket](ctx, view, runtimeRuleGrantKey(agent))
	if err == nil && found && !bucket.valid(agent) {
		return runtimeRuleGrantBucket{}, false, ErrNodeIntegrity
	}
	return bucket, found, err
}

// WriteRuntimeRuleGrant edits the current primary credential's policy and audit event at one root.
func (s *TenantStore) WriteRuntimeRuleGrant(ctx context.Context, tenant, credential string, in storage.RuleGrantInput) (storage.RuleGrant, error) {
	var empty storage.RuleGrant
	row := storage.RuleGrant{RuleGrantActor: in.RuleGrantActor, Resource: in.Resource, ResourceID: in.ResourceID, Action: in.Action, Channel: in.Channel}
	if !storage.ValidRuntimeIdentifier(tenant) || !validRuntimeRuleGrant(row) || in.Enabled == nil ||
		in.ExpectedVersion == nil || *in.ExpectedVersion < 0 || *in.ExpectedVersion == math.MaxInt64 {
		return empty, runtimeFault("VALIDATION", "Supply a valid Agent, rule resource, channel, enabled flag and expected grant version.")
	}
	row.Enabled = *in.Enabled
	plan := func(tx *runtimeMutation, receipts runtimeKeyedReceipts[storage.CommandKey]) (storage.RuleGrant, error) {
		if in.RequestID != "" {
			key := storage.ProjectKey{Tenant: tenant, Project: in.Project}
			if _, err := ownerProject(ctx, tx.snapshot, key, credential); err != nil {
				return empty, err
			}
		}
		return in.Record(ctx, receipts, func() (storage.RuleGrant, error) {
			target := storage.RuntimeCredentialChange{Tenant: tenant, AgentID: in.AgentID, OwnerCredential: credential}
			current, err := readPrimaryCredential(ctx, tx.snapshot, target)
			if err != nil {
				return empty, err
			}
			if current.project.ID != in.Project {
				return empty, runtimeFault("NOT_FOUND", "Agent not found in the grant project.")
			}
			if row.Enabled {
				if !current.active() {
					return empty, runtimeFault("CONFLICT", "Only an active credential can receive a rule grant.")
				}
				tx.deadline = current.token.Expires
			}
			if row.Resource == storage.RuleSetResource {
				if _, err := loadRuntimeRuleSet(ctx, tx.snapshot, row.ResourceID); err != nil {
					return empty, err
				}
			}
			return tx.writeRuntimeRuleGrant(ctx, current, row, *in.ExpectedVersion)
		})
	}
	out, err := runRuntimeKeyedCommand(ctx, s, tenant, in.RequestID, credentialReceiptKey, plan)
	return out, reconcileRequestMutation(in.RequestID, err, "Read the current rule grant before retrying this edit.")
}

func (tx *runtimeMutation) writeRuntimeRuleGrant(ctx context.Context, current primaryCredential, row storage.RuleGrant, expected int64) (storage.RuleGrant, error) {
	var empty storage.RuleGrant
	bucket, found, err := readRuntimeRuleGrantBucket(ctx, tx.snapshot, row.AgentID)
	if err != nil {
		return empty, err
	}
	if found && !bucket.matches(current.token) {
		return empty, ErrNodeIntegrity
	}
	if !found {
		bucket = runtimeRuleGrantBucket{RuleGrantActor: row.RuleGrantActor, TokenID: current.token.ID, Generation: current.token.Generation}
	}
	index, exists := slices.BinarySearchFunc(bucket.Grants, row, compareRuntimeRuleGrants)
	var version int64
	if exists {
		version = bucket.Grants[index].Version
	}
	if expected != version {
		return empty, runtimeFault("VERSION_CONFLICT", "Rule grant changed. Read its current version before editing.")
	}
	row.Version = version + 1
	if exists {
		bucket.Grants[index] = row
	} else {
		bucket.Grants = slices.Insert(bucket.Grants, index, row)
	}
	if err := tx.put(runtimeRuleGrantKey(row.AgentID), bucket); err != nil {
		return empty, err
	}
	detail := fmt.Sprintf("%s/%s/%s/%s/%t", row.AgentID, row.ResourceID, row.Action, row.Channel, row.Enabled)
	if err := tx.event(&current.project, storage.RuntimeProjectEvent{Actor: runtimeOwner, Kind: "rule.grant_changed",
		Status: detail, At: current.at}); err != nil {
		return empty, err
	}
	return row, tx.put("project/"+current.project.ID, current.project)
}

func (s *TenantStore) ListRuntimeRuleGrants(ctx context.Context, tenant, credential string, in storage.RuleGrantActor) (
	_ []storage.RuleGrant, resultErr error,
) {
	if !storage.ValidRuntimeIdentifier(tenant) || !validRuleGrantActor(in) {
		return nil, runtimeFault("VALIDATION", "Supply a valid project and Agent.")
	}
	view, err := s.OpenSnapshot(ctx, tenant)
	if err != nil {
		return nil, err
	}
	defer view.finishSnapshotRead(ctx, &resultErr)
	current, err := readPrimaryCredential(ctx, view, storage.RuntimeCredentialChange{Tenant: tenant, AgentID: in.AgentID, OwnerCredential: credential})
	if err != nil {
		return nil, err
	}
	if current.project.ID != in.Project {
		return []storage.RuleGrant{}, nil
	}
	bucket, found, err := readRuntimeRuleGrantBucket(ctx, view, in.AgentID)
	if err != nil {
		return nil, err
	}
	if !found {
		return []storage.RuleGrant{}, nil
	}
	if !bucket.matches(current.token) {
		return nil, ErrNodeIntegrity
	}
	return bucket.Grants, nil
}

// transferRuntimeRuleGrants moves both enabled and disabled versions to the new primary atomically.
func (tx *runtimeMutation) transferRuntimeRuleGrants(ctx context.Context, previous, next runtimeCredential) error {
	bucket, found, err := readRuntimeRuleGrantBucket(ctx, tx.snapshot, previous.Agent)
	if err != nil || !found {
		return err
	}
	if !bucket.matches(previous) {
		return ErrNodeIntegrity
	}
	bucket.TokenID, bucket.Generation = next.ID, next.Generation
	return tx.put(runtimeRuleGrantKey(previous.Agent), bucket)
}

type runtimeRuleAccess struct {
	actor   storage.RuntimeActor
	expires time.Time
	grants  []storage.RuleGrant
}

func readRuntimeRuleAccess(ctx context.Context, view Snapshot, project, credential, channel string) (runtimeRuleAccess, error) {
	var out runtimeRuleAccess
	token, err := readActiveRuntimeCredential(ctx, view, credentialKey(credential))
	if err != nil {
		return out, err
	}
	out.actor, out.expires, err = resolveRuntimeCredentialActor(ctx, view, project, token, true)
	if err != nil || out.actor.Owner {
		return out, err
	}
	if project != "" && out.actor.Project != project {
		return out, runtimeFault("FORBIDDEN", "Project access denied.")
	}
	if out.actor.CredentialPolicy != "" || !token.isPrimary() ||
		(channel != storage.CredentialChannelMCP && channel != storage.CredentialChannelREST) {
		return out, nil
	}
	bucket, found, err := readRuntimeRuleGrantBucket(ctx, view, out.actor.ID)
	if err != nil || !found || !bucket.matches(token) {
		return out, err
	}
	for _, row := range bucket.Grants {
		if row.Enabled && row.Channel == channel {
			out.grants = append(out.grants, row)
		}
	}
	return out, nil
}

func authorizeRuntimeRuleEdit(ctx context.Context, view Snapshot, project, credential, resource, id, action string) (runtimeRuleAccess, error) {
	access, err := readRuntimeRuleAccess(ctx, view, project, credential, storage.CredentialRequestChannel(ctx))
	if err != nil || access.actor.Owner {
		return access, err
	}
	if !slices.ContainsFunc(access.grants, func(grant storage.RuleGrant) bool {
		return grant.Resource == resource && grant.ResourceID == id && grant.Action == action
	}) {
		return access, runtimeFault("FORBIDDEN", "This identity lacks a rule grant for the requested object and channel.")
	}
	return access, nil
}

func (s *TenantStore) ReadRuntimeRuleGrantsForDiscovery(ctx context.Context, tenant, credential string) (
	_ storage.RuntimeActor, _, _ bool, resultErr error,
) {
	if !storage.ValidRuntimeIdentifier(tenant) {
		return storage.RuntimeActor{}, false, false, runtimeFault("VALIDATION", "Supply a valid tenant.")
	}
	view, err := s.OpenSnapshot(ctx, tenant)
	if err != nil {
		return storage.RuntimeActor{}, false, false, err
	}
	defer view.finishSnapshotRead(ctx, &resultErr)
	access, err := readRuntimeRuleAccess(ctx, view, "", credential, storage.CredentialChannelMCP)
	draft, override := access.actor.Owner, access.actor.Owner
	for _, grant := range access.grants {
		draft = draft || grant.Action == storage.EditRuleDraft
		override = override || grant.Action == storage.EditRuleOverride
	}
	return access.actor, draft, override, err
}
