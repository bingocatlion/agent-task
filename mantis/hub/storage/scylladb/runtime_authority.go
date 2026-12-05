// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"crypto/rand"
	"errors"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"mantis.local/mantis/hub/storage"
)

const runtimeOwner = "owner"

type runtimeAgent struct {
	Name, Home string
	Disabled   bool
	Generation int64
}

type runtimeCredential struct {
	Agent, Project, Channel, Policy string
	ID, Label                       string
	Generation                      int64
	GrantEpoch                      int64
	Expires                         time.Time
	RevokedAt                       *time.Time `json:",omitempty"`
	OriginalExpiry                  *time.Time `json:",omitempty"`
	LastUsedAt                      *time.Time `json:",omitempty"`
	Primary                         bool       `json:",omitempty"`
}

func (token runtimeCredential) isPrimary() bool { return token.Generation == 1 || token.Primary }

func (token runtimeCredential) activeAt(at time.Time) bool {
	return token.RevokedAt == nil && token.Expires.After(at)
}

func (token runtimeCredential) displayExpiry() time.Time {
	if token.OriginalExpiry != nil {
		return *token.OriginalExpiry
	}
	return token.Expires
}

type runtimeGrant struct {
	storage.AgentProjectGrant
	CredentialEpoch int64
}

func grantKey(project, agent string) string { return "grant/" + project + "/" + agent }
func credentialKey(bearer string) string    { return "credential/" + contentRef([]byte(bearer)) }

func credentialGenerationKey(agent string, generation int64) string {
	return "credential-generation/" + agent + "/" + strconv.FormatInt(generation, 10)
}

func validScope(scope string) bool { return scope == "read" || scope == "write" || scope == "admin" }

func runtimeActor(ctx context.Context, snap Snapshot, project, bearer string) (storage.RuntimeActor, time.Time, error) {
	return resolveRuntimeActor(ctx, snap, project, bearer, false)
}

func resolveRuntimeActor(ctx context.Context, snap Snapshot, project, bearer string, discovery bool) (storage.RuntimeActor, time.Time, error) {
	if bearer == "" {
		return storage.RuntimeActor{}, time.Time{}, runtimeFault("UNAUTHORIZED", "An active Agent credential is required.")
	}
	return resolveRuntimeActorKey(ctx, snap, project, credentialKey(bearer), discovery)
}

func resolveRuntimeActorKey(ctx context.Context, snap Snapshot, project, key string, discovery bool) (storage.RuntimeActor, time.Time, error) {
	token, err := readActiveRuntimeCredential(ctx, snap, key)
	if err != nil {
		return storage.RuntimeActor{}, time.Time{}, err
	}
	return resolveRuntimeCredentialActor(ctx, snap, project, token, discovery)
}

// readActiveRuntimeCredential checks the token's own revocation and expiration.
func readActiveRuntimeCredential(ctx context.Context, snap Snapshot, key string) (runtimeCredential, error) {
	token, found, err := record[runtimeCredential](ctx, snap, key)
	if err != nil {
		return runtimeCredential{}, err
	}
	if !found || token.RevokedAt != nil || (token.Agent != runtimeOwner && !token.activeAt(snap.observedTime())) {
		return runtimeCredential{}, runtimeFault("UNAUTHORIZED", "An active Agent credential is required.")
	}
	return token, nil
}

// resolveRuntimeCredentialActor checks channel, identity and grant in the token's snapshot.
func resolveRuntimeCredentialActor(ctx context.Context, snap Snapshot, project string, token runtimeCredential, discovery bool) (storage.RuntimeActor, time.Time, error) {
	var actor storage.RuntimeActor
	var zero time.Time
	if !storage.AllowsCredentialChannel(ctx, token.Channel) || (!discovery && !storage.AllowsCredentialOperation(ctx, token.Policy, project)) {
		return actor, zero, runtimeFault("FORBIDDEN", "This credential is not permitted for the operation.")
	}
	agent, found, err := record[runtimeAgent](ctx, snap, "agent/"+token.Agent)
	if err != nil {
		return actor, zero, err
	}
	if !found || agent.Disabled {
		return actor, zero, runtimeFault("UNAUTHORIZED", "An active Agent credential is required.")
	}
	if discovery {
		project = token.Project
	}
	actor = storage.RuntimeActor{ID: token.Agent, Name: agent.Name, Project: project, CredentialPolicy: token.Policy}
	if token.Agent == runtimeOwner {
		actor.Owner, actor.Scope = true, "admin"
		return actor, zero, nil
	}
	if token.Project != project {
		return storage.RuntimeActor{}, zero, runtimeFault("FORBIDDEN", "Project access denied.")
	}
	grant, found, err := record[runtimeGrant](ctx, snap, grantKey(project, token.Agent))
	if err != nil {
		return storage.RuntimeActor{}, zero, err
	}
	if !found || !grant.Enabled || !validScope(grant.Scope) || grant.CredentialEpoch != token.GrantEpoch {
		return storage.RuntimeActor{}, zero, runtimeFault("UNAUTHORIZED", "An active project grant and credential are required.")
	}
	actor.Scope, actor.Reviewer = grant.Scope, grant.Reviewer
	return actor, token.Expires, nil
}

func requireRuntimeOwner(ctx context.Context, snap Snapshot, bearer string) error {
	actor, _, err := runtimeActor(ctx, snap, "", bearer)
	if err == nil && !actor.Owner {
		err = runtimeFault("FORBIDDEN", "Owner access is required.")
	}
	return err
}

// BootstrapRuntimeOwner binds the bootstrap credential digest to the reserved Owner.
func (s *TenantStore) BootstrapRuntimeOwner(ctx context.Context, tenant, bearer string) error {
	if !storage.ValidRuntimeIdentifier(tenant) || len(bearer) < storage.MinScyllaOwnerCredentialLength {
		return runtimeFault("VALIDATION", "Supply a valid tenant and Owner credential.")
	}
	err := s.bootstrapRuntimeOwner(ctx, tenant, bearer)
	if !errors.Is(err, ErrCollectionActive) {
		return err
	}
	if err := s.recoverKnowledgeRetentionFence(ctx, tenant, bearer); err != nil {
		return err
	}
	return s.bootstrapRuntimeOwner(ctx, tenant, bearer)
}

func (s *TenantStore) bootstrapRuntimeOwner(ctx context.Context, tenant, bearer string) error {
	_, err := runRuntimeMutation(ctx, s, tenant, func(tx *runtimeMutation) (bool, error) {
		_, exists, err := record[runtimeAgent](ctx, tx.snapshot, "agent/"+runtimeOwner)
		if err != nil {
			return false, err
		}
		if exists {
			return true, requireRuntimeOwner(ctx, tx.snapshot, bearer)
		}
		_, exists, err = record[runtimeCredential](ctx, tx.snapshot, credentialKey(bearer))
		if err != nil {
			return false, err
		}
		if exists {
			return false, runtimeFault("CONFLICT", "The bootstrap credential digest is already assigned.")
		}
		if err := tx.put("agent/"+runtimeOwner, runtimeAgent{Name: "Owner"}); err != nil {
			return false, err
		}
		return true, tx.put(credentialKey(bearer), runtimeCredential{Agent: runtimeOwner, ID: runtimeOwner, Channel: storage.CredentialChannelBoth})
	})
	return err
}

// CreateRuntimeProject creates the project and its initial event cursor.
func (s *TenantStore) CreateRuntimeProject(ctx context.Context, key storage.ProjectKey, bearer, unblockOn string) (storage.RuntimeProject, error) {
	return s.CreateRuntimeProjectWithReceipt(ctx, key, bearer, storage.ProjectCreationCommand{
		Project: storage.RuntimeProject{ID: key.Project, UnblockOn: unblockOn},
	})
}

func (s *TenantStore) CreateRuntimeProjectWithReceipt(ctx context.Context, key storage.ProjectKey, bearer string, cmd storage.ProjectCreationCommand) (storage.RuntimeProject, error) {
	if !validProject(key) || cmd.Project.ID != key.Project || (cmd.Project.UnblockOn != "done" && cmd.Project.UnblockOn != "review") {
		return storage.RuntimeProject{}, runtimeFault("VALIDATION", "Supply a valid project and dependency policy.")
	}
	plan := func(tx *runtimeMutation, receipts runtimeKeyedReceipts[storage.CommandKey]) (storage.RuntimeProject, error) {
		if err := requireRuntimeOwner(ctx, tx.snapshot, bearer); err != nil {
			return storage.RuntimeProject{}, err
		}
		return cmd.Record(ctx, receipts, func() (storage.RuntimeProject, error) {
			return cmd.Project, tx.insertRuntimeProject(ctx, cmd)
		})
	}
	out, err := runRuntimeKeyedCommand(ctx, s, key.Tenant, cmd.RequestID, credentialReceiptKey, plan)
	if cmd.RequestID != "" && errors.Is(err, ErrCommitUnknown) {
		return storage.RuntimeProject{}, runtimeFault("COMMIT_UNKNOWN", "Replay the original request with the same identifier and parameters to reconcile the result.")
	}
	return out, err
}

func (tx *runtimeMutation) insertRuntimeProject(ctx context.Context, cmd storage.ProjectCreationCommand) error {
	id := cmd.Project.ID
	_, exists, err := record[runtimeProject](ctx, tx.snapshot, "project/"+id)
	if err != nil {
		return err
	}
	if exists {
		return runtimeFault("CONFLICT", "Project already exists.")
	}
	projects, err := readProjectDirectory(ctx, tx.snapshot)
	if err != nil {
		return err
	}
	position, indexed := slices.BinarySearch(projects, id)
	if indexed {
		return ErrNodeIntegrity
	}
	if err := tx.put(projectDirectoryKey, slices.Insert(projects, position, id)); err != nil {
		return err
	}
	if err := tx.put(taskDirectoryKey(id), 0); err != nil {
		return err
	}
	if err := tx.put(leaseBucketsKey(id), []int64{}); err != nil {
		return err
	}
	project := runtimeProject{RuntimeProject: cmd.Project, Agents: []string{}, MemoryCatalogReady: true}
	if cmd.RequestID != "" {
		err := tx.event(&project, storage.RuntimeProjectEvent{Actor: runtimeOwner, Kind: "project_created", Status: "active", At: tx.snapshot.observedTime()})
		if err != nil {
			return err
		}
	}
	return tx.put("project/"+id, project)
}

// CreateRuntimeAgent publishes an identity, primary grant and project-bound token together.
func (s *TenantStore) CreateRuntimeAgent(ctx context.Context, in storage.RuntimeAgentDraft) (storage.RuntimeActor, time.Time, error) {
	issued, err := s.CreateRuntimeAgentWithReceipt(ctx, storage.RuntimeAgentCreation{RuntimeAgentDraft: in})
	return issued.Actor, issued.Expires, err
}

func (s *TenantStore) CreateRuntimeAgentWithReceipt(ctx context.Context, in storage.RuntimeAgentCreation) (storage.RuntimeIssuedCredential, error) {
	var empty storage.RuntimeIssuedCredential
	if !validProject(in.ProjectKey) || !storage.ValidRuntimeIdentifier(in.ID) || in.ID == runtimeOwner || len(in.Credential) < 16 ||
		strings.TrimSpace(in.Name) == "" || len(in.Name) > 256 || !validScope(in.Scope) {
		return empty, runtimeFault("VALIDATION", "Supply a valid Agent, scope and credential.")
	}
	plan := func(tx *runtimeMutation, receipts runtimeKeyedReceipts[storage.CommandKey]) (storage.RuntimeIssuedCredential, error) {
		project, err := ownerProject(ctx, tx.snapshot, in.ProjectKey, in.OwnerCredential)
		if err != nil {
			return empty, err
		}
		return in.Record(ctx, receipts, storage.CredentialRotationKey(in.OwnerCredential),
			func(prior storage.RuntimeIssuedCredential) (bool, error) {
				return createdPrimaryCredentialActive(ctx, tx.snapshot, in, prior)
			}, func() (storage.RuntimeIssuedCredential, error) {
				kind := ""
				if in.RequestID != "" {
					kind = "agent_created"
				}
				expires, err := tx.createRuntimeAgent(ctx, project, in.RuntimeAgentDraft, kind, "active")
				actor := storage.RuntimeActor{ID: in.ID, Project: in.Project, Name: in.Name, Scope: in.Scope, Reviewer: in.Reviewer}
				return storage.InitialAgentCredential(actor, in.Credential, expires), err
			})
	}
	out, err := runRuntimeKeyedCommand(ctx, s, in.Tenant, in.RequestID, credentialReceiptKey, plan)
	if in.RequestID != "" && errors.Is(err, ErrCommitUnknown) {
		return empty, runtimeFault("COMMIT_UNKNOWN", "Replay the original request with the same identifier and parameters to reconcile the result.")
	}
	return out, err
}

func createdPrimaryCredentialActive(ctx context.Context, view Snapshot, in storage.RuntimeAgentCreation, prior storage.RuntimeIssuedCredential) (bool, error) {
	current, err := readPrimaryCredential(ctx, view, storage.RuntimeCredentialChange{Tenant: in.Tenant, Project: in.Project,
		OwnerCredential: in.OwnerCredential, AgentID: prior.Actor.ID})
	var fault *storage.TaskClaimError
	if errors.As(err, &fault) && (fault.Code == "NOT_FOUND" || fault.Code == "CONFLICT" || fault.Code == "VALIDATION") {
		return false, nil
	}
	return err == nil && current.active() && current.token.Generation == 1 &&
		current.key == credentialKey(prior.Token) && current.agent.Name == prior.Actor.Name &&
		current.grant.Scope == prior.Actor.Scope && current.grant.Reviewer == prior.Actor.Reviewer, err
}

func (tx *runtimeMutation) createRuntimeAgent(ctx context.Context, project runtimeProject, in storage.RuntimeAgentDraft, eventKind, eventStatus string) (time.Time, error) {
	for _, key := range []string{"agent/" + in.ID, credentialKey(in.Credential)} {
		if _, exists, err := tx.snapshot.Get(ctx, key); err != nil {
			return time.Time{}, err
		} else if exists {
			return time.Time{}, runtimeFault("CONFLICT", "Agent or credential already exists.")
		}
	}
	expires := tx.snapshot.observedTime().Add(storage.AgentCredentialLifetime)
	if err := tx.put("agent/"+in.ID, runtimeAgent{Name: in.Name, Home: in.Project, Generation: 1}); err != nil {
		return time.Time{}, err
	}
	grant := runtimeGrant{AgentProjectGrant: storage.AgentProjectGrant{Project: in.Project, Scope: in.Scope, Reviewer: in.Reviewer,
		Enabled: true, Primary: true, Version: 1}, CredentialEpoch: 1}
	if err := addProjectAgent(ctx, tx.snapshot, &project, in.ID); err != nil {
		return time.Time{}, err
	}
	if eventKind != "" {
		if err := tx.event(&project, storage.RuntimeProjectEvent{Kind: eventKind, Status: eventStatus,
			Actor: in.ID, At: tx.snapshot.observedTime()}); err != nil {
			return time.Time{}, err
		}
	}
	if err := tx.put("project/"+project.ID, project); err != nil {
		return time.Time{}, err
	}
	if err := tx.put(grantKey(in.Project, in.ID), grant); err != nil {
		return time.Time{}, err
	}
	if err := tx.put(credentialGenerationKey(in.ID, 1), credentialKey(in.Credential)); err != nil {
		return time.Time{}, err
	}
	return expires, tx.put(credentialKey(in.Credential), runtimeCredential{Agent: in.ID, Project: in.Project,
		Channel: storage.CredentialChannelBoth, ID: in.ID, Generation: 1, GrantEpoch: 1, Expires: expires})
}

// IssueRuntimeCredential issues a credential only for the current generation of one project grant.
func (s *TenantStore) IssueRuntimeCredential(ctx context.Context, in storage.RuntimeCredentialChange) (storage.RuntimeIssuedCredential, error) {
	var empty storage.RuntimeIssuedCredential
	if !validCredentialIdentity(in) || (in.Project != "" && !storage.ValidRuntimeIdentifier(in.Project)) ||
		len(in.NewCredential) < 16 || in.Lifetime <= 0 || in.Lifetime > storage.AgentCredentialMaxLifetime ||
		(in.RequestID != "" && !storage.ValidRuntimeIdentifier(in.RequestID)) ||
		(in.Channel != storage.CredentialChannelBoth && in.Channel != storage.CredentialChannelREST && in.Channel != storage.CredentialChannelMCP) {
		return empty, runtimeFault("VALIDATION", "Supply a valid project, Agent and credential.")
	}
	if _, err := storage.CredentialPermissions(in.PermissionPolicy); err != nil {
		return empty, runtimeFault("VALIDATION", "Invalid credential permission policy.")
	}
	id := "token_" + rand.Text()
	plan := func(tx *runtimeMutation, receipts runtimeKeyedReceipts[storage.CommandKey]) (storage.RuntimeIssuedCredential, error) {
		agent, err := credentialIdentity(ctx, tx.snapshot, in)
		if err != nil {
			return empty, err
		}
		target := in
		if target.Project == "" {
			target.Project = agent.Home
		}
		project, err := projectRecord(ctx, tx.snapshot, target.Project)
		if err != nil {
			return empty, err
		}
		grant, exists, err := record[runtimeGrant](ctx, tx.snapshot, grantKey(target.Project, target.AgentID))
		if err != nil {
			return empty, err
		}
		if !exists || !grant.Enabled || agent.Disabled {
			return empty, runtimeFault("FORBIDDEN", "An active Agent and project grant are required.")
		}
		return in.RecordIssuance(ctx, agent.Home, target.Project, receipts, storage.CredentialRotationKey(in.OwnerCredential),
			func(prior storage.RuntimeIssuedCredential) (bool, error) {
				credential, found, err := record[runtimeCredential](ctx, tx.snapshot, credentialKey(prior.Token))
				return found && credential.ID == prior.TokenID && credential.Agent == target.AgentID && credential.Project == target.Project &&
					credential.GrantEpoch == grant.CredentialEpoch && credential.Generation == prior.Generation &&
					credential.activeAt(tx.snapshot.observedTime()), err
			}, func() (storage.RuntimeIssuedCredential, error) {
				return issueRuntimeCredential(ctx, tx, target, id, agent, project, grant)
			})
	}
	return runRuntimeKeyedCommand(ctx, s, in.Tenant, in.RequestID, credentialReceiptKey, plan)
}

// issueRuntimeCredential writes authority, the generation index and the event under one tenant root.
func issueRuntimeCredential(ctx context.Context, tx *runtimeMutation, in storage.RuntimeCredentialChange, id string,
	agent runtimeAgent, project runtimeProject, grant runtimeGrant) (storage.RuntimeIssuedCredential, error) {
	var empty storage.RuntimeIssuedCredential
	key := credentialKey(in.NewCredential)
	if _, exists, err := tx.snapshot.Get(ctx, key); err != nil {
		return empty, err
	} else if exists {
		return empty, runtimeFault("CONFLICT", "Credential already exists.")
	}
	if agent.Generation == math.MaxInt64 {
		return empty, errors.New("ScyllaDB credential generation is exhausted")
	}
	agent.Generation++
	at := tx.snapshot.observedTime()
	out := storage.RuntimeIssuedCredential{RuntimeCredentialMetadata: storage.RuntimeCredentialMetadata{
		Actor:   storage.RuntimeActor{ID: in.AgentID, Project: in.Project, Name: agent.Name, Scope: grant.Scope, Reviewer: grant.Reviewer},
		TokenID: id, Generation: agent.Generation, Expires: at.Add(in.Lifetime),
	}, Token: in.NewCredential}
	if err := tx.put("agent/"+in.AgentID, agent); err != nil {
		return empty, err
	}
	if err := tx.put(key, runtimeCredential{Agent: in.AgentID, Project: in.Project, GrantEpoch: grant.CredentialEpoch,
		Channel: in.Channel, Policy: in.PermissionPolicy, ID: id, Label: in.Label, Generation: out.Generation, Expires: out.Expires}); err != nil {
		return empty, err
	}
	if err := tx.put(credentialGenerationKey(in.AgentID, out.Generation), key); err != nil {
		return empty, err
	}
	if err := tx.event(&project, storage.RuntimeProjectEvent{Kind: "agent_credential_issued", Status: "active", Actor: runtimeOwner, At: at}); err != nil {
		return empty, err
	}
	return out, tx.put("project/"+project.ID, project)
}

func validGrantTarget(in storage.RuntimeCredentialChange) bool {
	return validCredentialIdentity(in) && storage.ValidRuntimeIdentifier(in.Project)
}

func grantTarget(ctx context.Context, snap Snapshot, in storage.RuntimeCredentialChange) (runtimeAgent, runtimeProject, error) {
	agent, err := credentialIdentity(ctx, snap, in)
	if err != nil {
		return runtimeAgent{}, runtimeProject{}, err
	}
	project, err := projectRecord(ctx, snap, in.Project)
	return agent, project, err
}

// PutRuntimeProjectGrant publishes the grant, credential fence and project event in one head change.
func (s *TenantStore) PutRuntimeProjectGrant(ctx context.Context, in storage.RuntimeCredentialChange, input storage.AgentProjectGrant, expected int64) (storage.AgentProjectGrant, error) {
	if !validGrantTarget(in) || expected < 0 || (input.Enabled && !validScope(input.Scope)) {
		return storage.AgentProjectGrant{}, runtimeFault("VALIDATION", "Supply a valid project, Agent and grant version.")
	}
	input.Project = in.Project
	cmd := storage.ProjectGrantCommand{AgentID: in.AgentID, Grant: input, ExpectedVersion: expected, RequestID: in.RequestID}
	plan := func(tx *runtimeMutation, receipts runtimeKeyedReceipts[storage.CommandKey]) (storage.AgentProjectGrant, error) {
		agent, project, err := grantTarget(ctx, tx.snapshot, in)
		if err != nil {
			return storage.AgentProjectGrant{}, err
		}
		return cmd.Record(ctx, receipts, func() (storage.AgentProjectGrant, error) {
			return tx.changeProjectGrant(ctx, in, agent, project, cmd)
		})
	}
	out, err := runRuntimeKeyedCommand(ctx, s, in.Tenant, in.RequestID, credentialReceiptKey, plan)
	if in.RequestID != "" && errors.Is(err, ErrCommitUnknown) {
		return storage.AgentProjectGrant{}, runtimeFault("COMMIT_UNKNOWN", "Replay the original request with the same identifier and parameters to reconcile the result.")
	}
	return out, err
}

func (tx *runtimeMutation) changeProjectGrant(ctx context.Context, in storage.RuntimeCredentialChange, agent runtimeAgent,
	project runtimeProject, cmd storage.ProjectGrantCommand) (storage.AgentProjectGrant, error) {
	var out storage.AgentProjectGrant
	input, expected := cmd.Grant, cmd.ExpectedVersion
	key := grantKey(in.Project, in.AgentID)
	grant, exists, err := record[runtimeGrant](ctx, tx.snapshot, key)
	if err != nil {
		return out, err
	}
	if grant.Version != expected || (agent.Home == in.Project && !input.Enabled) {
		return out, runtimeFault("CONFLICT", "The project grant cannot be changed with this version or scope.")
	}
	scope, reviewer := input.Scope, input.Reviewer
	if !input.Enabled {
		if !exists {
			return out, runtimeFault("NOT_FOUND", "Project grant not found.")
		}
		scope, reviewer = grant.Scope, grant.Reviewer
	}
	if exists && grant.Enabled == input.Enabled && grant.Scope == scope && grant.Reviewer == reviewer {
		return grant.AgentProjectGrant, nil
	}
	previouslyDisabled := exists && !grant.Enabled
	if grant.Version == math.MaxInt64 || (!input.Enabled && grant.CredentialEpoch == math.MaxInt64) {
		return out, errors.New("ScyllaDB grant generation is exhausted")
	}
	grant.CredentialEpoch = max(grant.CredentialEpoch, 1)
	kind, state := "agent_project_grant_updated", "active"
	if !input.Enabled {
		grant.CredentialEpoch++
		kind, state = "agent_project_grant_revoked", "disabled"
		if err := tx.expireProjectCredentials(ctx, in, agent.Generation); err != nil {
			return out, err
		}
	}
	if !input.Enabled || previouslyDisabled {
		// A grant disabled by an older Hub can still have dormant repository ref entries.
		if err := tx.dropProjectRefGrants(ctx, in, project); err != nil {
			return out, err
		}
	}
	grant.AgentProjectGrant = storage.AgentProjectGrant{Project: in.Project, Scope: scope, Reviewer: reviewer,
		Enabled: input.Enabled, Primary: agent.Home == in.Project, Version: grant.Version + 1}
	if err := addProjectAgent(ctx, tx.snapshot, &project, in.AgentID); err != nil {
		return out, err
	}
	if err := tx.put(key, grant); err != nil {
		return out, err
	}
	if !grant.Enabled || grant.Reviewer || grant.Scope == "read" {
		if _, err := tx.disableAgentRunnerPolicy(ctx, &project, in.AgentID); err != nil {
			return out, err
		}
	}
	if err := tx.event(&project, storage.RuntimeProjectEvent{Kind: kind, Status: state, Actor: runtimeOwner, At: tx.snapshot.observedTime()}); err != nil {
		return out, err
	}
	return grant.AgentProjectGrant, tx.put("project/"+project.ID, project)
}

// RevokeRuntimeAgent disables all credential scopes for the identity at the next head.
func (s *TenantStore) RevokeRuntimeAgent(ctx context.Context, tenant, owner, target string) error {
	return s.DeactivateRuntimeAgent(ctx, storage.RuntimeAgentDeactivation{Tenant: tenant, AgentID: target, OwnerCredential: owner})
}

func (s *TenantStore) DeactivateRuntimeAgent(ctx context.Context, cmd storage.RuntimeAgentDeactivation) error {
	if !storage.ValidRuntimeIdentifier(cmd.Tenant) || !storage.ValidRuntimeIdentifier(cmd.AgentID) || cmd.AgentID == runtimeOwner {
		return runtimeFault("VALIDATION", "Supply a valid non-Owner Agent.")
	}
	plan := func(tx *runtimeMutation, receipts runtimeKeyedReceipts[storage.CommandKey]) (struct{}, error) {
		if err := requireRuntimeOwner(ctx, tx.snapshot, cmd.OwnerCredential); err != nil {
			return struct{}{}, err
		}
		agent, exists, err := record[runtimeAgent](ctx, tx.snapshot, "agent/"+cmd.AgentID)
		if err != nil {
			return struct{}{}, err
		}
		if !exists {
			return struct{}{}, runtimeFault("NOT_FOUND", "Agent not found.")
		}
		return struct{}{}, cmd.Record(ctx, agent.Home, receipts, func() error {
			return tx.deactivateRuntimeAgent(ctx, cmd, agent)
		})
	}
	_, err := runRuntimeKeyedCommand(ctx, s, cmd.Tenant, cmd.RequestID, credentialReceiptKey, plan)
	if cmd.RequestID != "" && errors.Is(err, ErrCommitUnknown) {
		return runtimeFault("COMMIT_UNKNOWN", "Replay the original request with the same identifier and parameters to reconcile the result.")
	}
	return err
}

func (tx *runtimeMutation) deactivateRuntimeAgent(ctx context.Context, cmd storage.RuntimeAgentDeactivation, agent runtimeAgent) error {
	if agent.Disabled {
		return nil
	}
	projects, err := readProjectDirectory(ctx, tx.snapshot)
	if err != nil {
		return err
	}
	for _, id := range projects {
		project, err := projectRecord(ctx, tx.snapshot, id)
		if err != nil {
			return err
		}
		changed, err := tx.disableAgentRunnerPolicy(ctx, &project, cmd.AgentID)
		if err != nil {
			return err
		}
		if cmd.RequestID != "" && id == agent.Home {
			err := tx.event(&project, storage.RuntimeProjectEvent{Kind: "agent_revoked", Actor: cmd.AgentID, Status: "disabled", At: tx.snapshot.observedTime()})
			if err != nil {
				return err
			}
			changed = true
		}
		if changed {
			if err := tx.put("project/"+id, project); err != nil {
				return err
			}
		}
	}
	agent.Disabled = true
	return tx.put("agent/"+cmd.AgentID, agent)
}
