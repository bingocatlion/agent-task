// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"regexp"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"mantis.local/mantis/hub/storage"
)

const (
	projectCollection    = "projects"
	credentialCollection = "credentials"
	agentCollection      = "agents"
	grantCollection      = "project_grants"
)

var identifier = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$`)

type projectID struct {
	Tenant  string `bson:"tenant"`
	Project string `bson:"project"`
}
type credentialID struct {
	Tenant string `bson:"tenant"`
	Digest string `bson:"digest"`
}
type agentID struct {
	Tenant string `bson:"tenant"`
	Actor  string `bson:"actor"`
}
type grantID struct {
	Tenant  string `bson:"tenant"`
	Project string `bson:"project"`
	Actor   string `bson:"actor"`
}

type credentialAuthority struct {
	Actor, Project, Channel, Policy string
	GrantEpoch                      int64     `bson:"grant_epoch,omitempty"`
	Expires                         time.Time `bson:"expires_at,omitempty"`
	ExpiresBeforeMillisecond        int       `bson:"expires_before_millisecond,omitempty"`
}

type authorityLookup func(context.Context, string, bson.D, any) error

type projectState struct {
	ID           projectID          `bson:"_id"`
	UnblockOn    string             `bson:"unblock_on"`
	EventCursor  int64              `bson:"event_cursor"`
	LeaseClock   time.Time          `bson:"lease_clock,omitempty"`
	RunnerPolicy *runnerAutoPolicy  `bson:"runner_policy,omitempty"`
	RuleVars     *ruleVariableState `bson:"rule_variables,omitempty"`
}

func keyForProject(key storage.ProjectKey) projectID {
	return projectID{Tenant: key.Tenant, Project: key.Project}
}

func digestCredential(credential string) string {
	digest := sha256.Sum256([]byte(credential))
	return hex.EncodeToString(digest[:])
}

func fault(code, message string) error { return &storage.TaskClaimError{Code: code, Message: message} }

// fenceActor rechecks the same records that revocation and grant changes update.
// A snapshot seeing stale authority cannot commit a write to a changed record.
func (s *Store) fenceActor(ctx context.Context, tenant, project, credential string) (storage.RuntimeActor, error) {
	return lookupRuntimeActor(ctx, tenant, project, credential, s.fence, false)
}

// lookupRuntimeActor shares the same credential, identity and grant checks for
// snapshot reads and fenced writes. Discovery resolves the credential's project
// without conferring permission for any operation in that project.
func lookupRuntimeActor(ctx context.Context, tenant, project, credential string, lookup authorityLookup, discover bool) (storage.RuntimeActor, error) {
	if credential == "" {
		return storage.RuntimeActor{}, fault("UNAUTHORIZED", "An active Agent credential is required.")
	}
	return lookupRuntimeActorByDigest(ctx, credentialID{Tenant: tenant, Digest: digestCredential(credential)}, project, lookup, discover)
}

func lookupRuntimeActorByDigest(ctx context.Context, id credentialID, project string, lookup authorityLookup, discover bool) (storage.RuntimeActor, error) {
	var token credentialAuthority
	return resolveRuntimeActorByDigest(ctx, id, project, lookup, discover, &token)
}

func resolveRuntimeActorByDigest(ctx context.Context, id credentialID, project string, lookup authorityLookup, discover bool, token *credentialAuthority) (storage.RuntimeActor, error) {
	var actor storage.RuntimeActor
	filter := bson.D{{Key: "_id", Value: id}, {Key: "active", Value: true},
		{Key: "$or", Value: bson.A{bson.D{{Key: "owner_key", Value: true}},
			bson.D{{Key: "expires_at", Value: bson.D{{Key: "$type", Value: "date"}}},
				{Key: "$expr", Value: bson.D{{Key: "$gt", Value: bson.A{"$expires_at", "$$NOW"}}}}}}},
	}
	if err := lookup(ctx, credentialCollection, filter, token); err != nil {
		return actor, missingAuthority(err)
	}
	if !storage.AllowsCredentialChannel(ctx, token.Channel) || (!discover && !storage.AllowsCredentialOperation(ctx, token.Policy, project)) {
		return actor, fault("FORBIDDEN", "This credential is not allowed to perform the requested operation.")
	}
	filter = bson.D{{Key: "_id", Value: agentID{Tenant: id.Tenant, Actor: token.Actor}}, {Key: "active", Value: true}}
	if err := lookup(ctx, agentCollection, filter, &actor); err != nil {
		return storage.RuntimeActor{}, missingAuthority(err)
	}
	if discover {
		project = token.Project
		if actor.Owner {
			project = ""
		}
	}
	actor.ID, actor.Project, actor.CredentialPolicy = token.Actor, project, token.Policy
	if actor.Owner {
		actor.Scope, actor.Reviewer = "admin", false
		return actor, nil
	}
	if token.Project != project || !identifier.MatchString(project) {
		return storage.RuntimeActor{}, fault("FORBIDDEN", "Project access denied.")
	}
	var grant struct {
		Scope           string
		Reviewer        bool
		CredentialEpoch int64 `bson:"credential_epoch"`
	}
	filter = bson.D{{Key: "_id", Value: grantID{Tenant: id.Tenant, Project: project, Actor: token.Actor}}, {Key: "active", Value: true}}
	if err := lookup(ctx, grantCollection, filter, &grant); err != nil {
		return storage.RuntimeActor{}, missingAuthority(err)
	}
	if !validAgentScope(grant.Scope) || !currentGrantEpoch(token.GrantEpoch, grant.CredentialEpoch) {
		return storage.RuntimeActor{}, fault("UNAUTHORIZED", "An active project grant is required.")
	}
	actor.Scope, actor.Reviewer = grant.Scope, grant.Reviewer
	return actor, nil
}

func validAgentScope(scope string) bool {
	return scope == "read" || scope == "write" || scope == "admin"
}

func currentGrantEpoch(token, grant int64) bool {
	return token >= 0 && grant >= 0 && max(token, 1) == max(grant, 1)
}

func (s *Store) readAuthority(ctx context.Context, collection string, filter bson.D, out any) error {
	return s.db.Collection(collection).FindOne(ctx, filter).Decode(out)
}

// fence obtains write authority without changing a business cursor. Snapshot
// readers resolve authority in the read view without advancing fence counters.
func (s *Store) fence(ctx context.Context, collection string, filter bson.D, out any) error {
	if s.readOnlyTransaction(ctx) {
		return s.readAuthority(ctx, collection, filter, out)
	}
	return s.db.Collection(collection).FindOneAndUpdate(ctx, filter,
		bson.D{{Key: "$inc", Value: bson.D{{Key: "write_fence", Value: 1}}}}).Decode(out)
}

func missingAuthority(err error) error {
	if errors.Is(err, mongo.ErrNoDocuments) {
		return fault("UNAUTHORIZED", "An active Agent credential and project grant are required.")
	}
	return err
}

// CreateRuntimeAgent installs one active identity, project grant and scoped token.
func (s *Store) CreateRuntimeAgent(ctx context.Context, in storage.RuntimeAgentDraft) (storage.RuntimeActor, time.Time, error) {
	issued, err := s.CreateRuntimeAgentWithReceipt(ctx, storage.RuntimeAgentCreation{RuntimeAgentDraft: in})
	return issued.Actor, issued.Expires, err
}

func (s *Store) CreateRuntimeAgentWithReceipt(ctx context.Context, in storage.RuntimeAgentCreation) (storage.RuntimeIssuedCredential, error) {
	var empty storage.RuntimeIssuedCredential
	if !identifier.MatchString(in.Tenant) || !identifier.MatchString(in.Project) || !identifier.MatchString(in.ID) || in.ID == "owner" ||
		len(in.Credential) < 16 || strings.TrimSpace(in.Name) == "" || len(in.Name) > 256 ||
		!validAgentScope(in.Scope) {
		return empty, fault("VALIDATION", "Supply a valid Agent, scope and credential.")
	}
	result := storage.RuntimeActor{ID: in.ID, Name: in.Name, Project: in.Project, Scope: in.Scope, Reviewer: in.Reviewer}
	return runCredentialMutationWithContendedReceipt(ctx, s, keyForProject(in.ProjectKey), in.RequestID, "", func(ctx context.Context) (storage.RuntimeIssuedCredential, error) {
		_, project, err := s.fenceOwnerProject(ctx, in.ProjectKey, in.OwnerCredential)
		if err != nil {
			return empty, err
		}
		return in.Record(ctx, credentialReceipts{store: s, tenant: in.Tenant}, storage.CredentialRotationKey(in.OwnerCredential),
			func(prior storage.RuntimeIssuedCredential) (bool, error) {
				return s.createdPrimaryCredentialActive(ctx, in, prior)
			}, func() (storage.RuntimeIssuedCredential, error) {
				expires, err := s.insertRuntimeAgent(ctx, in.RuntimeAgentDraft, project.LeaseClock)
				if err == nil && in.RequestID != "" {
					err = s.appendLeaseEvent(ctx, &project, "", result.ID, "agent_created", "active")
				}
				return storage.InitialAgentCredential(result, in.Credential, expires), err
			})
	})
}

func (s *Store) createdPrimaryCredentialActive(ctx context.Context, in storage.RuntimeAgentCreation, prior storage.RuntimeIssuedCredential) (bool, error) {
	current, err := s.fencePrimaryCredential(ctx, storage.RuntimeCredentialChange{Tenant: in.Tenant, Project: in.Project,
		OwnerCredential: in.OwnerCredential, AgentID: prior.Actor.ID})
	var conflict *storage.TaskClaimError
	if errors.As(err, &conflict) && (conflict.Code == "NOT_FOUND" || conflict.Code == "FORBIDDEN" || conflict.Code == "VALIDATION") {
		return false, nil
	}
	return err == nil && current.active() && current.token.Revoked == nil && current.token.Generation == 1 &&
		current.token.Authority.Channel == storage.CredentialChannelBoth && current.token.Authority.Policy == "" &&
		current.token.ID.Digest == digestCredential(prior.Token) && current.agent.Name == prior.Actor.Name &&
		current.grant.Scope == prior.Actor.Scope && current.grant.Reviewer == prior.Actor.Reviewer, err
}

// insertRuntimeAgent installs the primary credential under an existing project transaction.
func (s *Store) insertRuntimeAgent(ctx context.Context, in storage.RuntimeAgentDraft, now time.Time) (time.Time, error) {
	expires := now.Add(storage.AgentCredentialLifetime).UTC()
	writes := []struct {
		Collection string
		Document   bson.D
	}{
		{agentCollection, bson.D{{Key: "_id", Value: agentID{Tenant: in.Tenant, Actor: in.ID}}, {Key: "name", Value: in.Name}, {Key: "active", Value: true},
			{Key: "home_project", Value: in.Project}, {Key: "credential_generation", Value: int64(1)}}},
		{grantCollection, bson.D{{Key: "_id", Value: grantID{Tenant: in.Tenant, Project: in.Project, Actor: in.ID}},
			{Key: "scope", Value: in.Scope}, {Key: "reviewer", Value: in.Reviewer}, {Key: "active", Value: true},
			{Key: "credential_epoch", Value: int64(1)}, {Key: "version", Value: int64(1)}}},
		{credentialCollection, bson.D{{Key: "_id", Value: credentialID{Tenant: in.Tenant, Digest: digestCredential(in.Credential)}},
			{Key: "actor", Value: in.ID}, {Key: "project", Value: in.Project}, {Key: "channel", Value: storage.CredentialChannelBoth}, {Key: "active", Value: true},
			{Key: "expires_at", Value: expires}, {Key: "token_id", Value: in.ID},
			{Key: "generation", Value: int64(1)}, {Key: "grant_epoch", Value: int64(1)}}},
	}
	for _, write := range writes {
		if _, err := s.db.Collection(write.Collection).InsertOne(ctx, write.Document); err != nil {
			if mongo.IsDuplicateKeyError(err) {
				return time.Time{}, fault("CONFLICT", "Agent or credential already exists.")
			}
			return time.Time{}, err
		}
	}
	return expires, nil
}

func lostAuthority(err error) bool {
	var fault *storage.TaskClaimError
	return errors.As(err, &fault) && (fault.Code == "UNAUTHORIZED" || fault.Code == "FORBIDDEN")
}
