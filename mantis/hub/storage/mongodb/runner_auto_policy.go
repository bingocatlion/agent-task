// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"errors"
	"math"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"mantis.local/mantis/hub/storage"
)

type runnerAutoPolicy struct {
	Value    storage.AutoDispatchPolicy `bson:"value"`
	Version  int64                      `bson:"version"`
	Platform string                     `bson:"platform"`
}

// ReadRunnerAutoPolicy returns a project's current owner-managed policy.
func (s *Store) ReadRunnerAutoPolicy(ctx context.Context, key storage.ProjectKey, credential string) (storage.AutoDispatchPolicy, error) {
	var zero storage.AutoDispatchPolicy
	if !validProjectKey(key) {
		return zero, fault("VALIDATION", "Supply a valid project.")
	}
	return runTransaction(ctx, s.db.Client(), "", func(ctx context.Context) (storage.AutoDispatchPolicy, error) {
		actor, project, err := s.readAuthorizedProject(ctx, key, credential)
		if err != nil {
			return zero, err
		}
		if !actor.Owner {
			return zero, fault("FORBIDDEN", "Owner access is required.")
		}
		if project.RunnerPolicy == nil {
			return storage.AutoDispatchPolicy{Project: key.Project}, nil
		}
		return project.RunnerPolicy.Value, nil
	})
}

// PutRunnerAutoPolicy pins the latest enabled binding and a current execution grant.
func (s *Store) PutRunnerAutoPolicy(ctx context.Context, key storage.ProjectKey, credential string, input storage.AutoDispatchPolicy) (storage.AutoDispatchPolicy, error) {
	var zero storage.AutoDispatchPolicy
	if !validProjectKey(key) || (input.Project != "" && input.Project != key.Project) ||
		(input.Enabled && (!identifier.MatchString(input.BindingID) || !identifier.MatchString(input.AgentID) || input.AgentID == "owner")) {
		return zero, fault("VALIDATION", "Supply a valid project and, when enabling, a Runner binding and Agent.")
	}
	input.Project = key.Project
	return runTenantMutationWithContendedReceipt(ctx, s, keyForProject(key), input.RequestID, func(ctx context.Context, _ bool) (storage.AutoDispatchPolicy, error) {
		owner, err := s.fenceActor(ctx, key.Tenant, key.Project, credential)
		if err != nil {
			return zero, err
		}
		if !owner.Owner {
			return zero, fault("FORBIDDEN", "Owner access is required.")
		}
		return input.Record(ctx, credentialReceipts{store: s, tenant: key.Tenant}, func(input storage.AutoDispatchPolicy) (storage.AutoDispatchPolicy, error) {
			var token credentialID
			if input.Enabled {
				token, err = s.scheduledRunnerCredential(ctx, keyForProject(key), input.AgentID)
				if err != nil {
					return zero, schedulingAuthorizationError(err)
				}
				if _, err := s.runnerSchedulingActor(ctx, keyForProject(key), token, input.AgentID, s.fence); err != nil {
					return zero, schedulingAuthorizationError(err)
				}
			}
			project, err := s.fenceLeaseProject(ctx, key)
			if err != nil {
				return zero, err
			}
			if !input.Enabled {
				return s.disableRunnerPolicy(ctx, &project, owner.ID)
			}
			if _, err := s.workerCredentialDeadlineDigest(ctx, project, token.Digest); err != nil {
				return zero, schedulingAuthorizationError(err)
			}
			return s.enableRunnerPolicy(ctx, &project, owner.ID, input)
		})
	})
}

// enableRunnerPolicy saves the authorized binding and its observed version.
func (s *Store) enableRunnerPolicy(ctx context.Context, project *projectState, owner string, input storage.AutoDispatchPolicy) (storage.AutoDispatchPolicy, error) {
	binding, err := s.readRunnerBindingByID(ctx, project.ID, input.BindingID)
	if errors.Is(err, mongo.ErrNoDocuments) || (err == nil && !binding.Enabled) {
		return storage.AutoDispatchPolicy{}, schedulingAuthorizationError(err)
	}
	if err != nil {
		return storage.AutoDispatchPolicy{}, err
	}
	input.BindingVersion = binding.Version
	next := runnerAutoPolicy{Value: input, Platform: binding.BaseURL}
	return input, s.publishRunnerPolicy(ctx, project, next, owner, "dispatch_auto_enabled")
}

// disableRunnerPolicy retains the former coordinates while invalidating its generation.
func (s *Store) disableRunnerPolicy(ctx context.Context, project *projectState, actor string) (storage.AutoDispatchPolicy, error) {
	if project.RunnerPolicy == nil {
		return storage.AutoDispatchPolicy{Project: project.ID.Project}, nil
	}
	next := *project.RunnerPolicy
	if !next.Value.Enabled {
		return next.Value, nil
	}
	next.Value.Enabled = false
	return next.Value, s.publishRunnerPolicy(ctx, project, next, actor, "dispatch_auto_disabled")
}

// publishRunnerPolicy updates the policy and its audit event under the project fence.
func (s *Store) publishRunnerPolicy(ctx context.Context, project *projectState, policy runnerAutoPolicy, actor, kind string) error {
	policy.Version = 1
	if prior := project.RunnerPolicy; prior != nil {
		if prior.Version < 1 || prior.Version == math.MaxInt64 {
			return errors.New("MongoDB automatic Runner policy version is invalid or exhausted")
		}
		policy.Version = prior.Version + 1
	}
	set := bson.D{{Key: "$set", Value: bson.D{{Key: "runner_policy", Value: policy}}}}
	result, err := s.db.Collection(projectCollection).UpdateByID(ctx, project.ID, set)
	if err != nil {
		return err
	}
	if result.MatchedCount != 1 {
		return errors.New("MongoDB automatic Runner policy lost its project")
	}
	project.RunnerPolicy = &policy
	return s.appendLeaseEvent(ctx, project, "", actor, kind, "")
}

// readRunnerBindingByID validates a stored project's binding coordinates.
func (s *Store) readRunnerBindingByID(ctx context.Context, project projectID, binding string) (storage.DispatchBinding, error) {
	id := runnerBindingID{Scope: project, Binding: binding}
	var row runnerBinding
	err := s.db.Collection(runnerBindingCollection).FindOne(ctx, bson.D{{Key: "_id", Value: id}}).Decode(&row)
	if err == nil && (row.ID != id || !validStoredBinding(row, project) || !validRunnerEndpoint(row.Value.BaseURL)) {
		err = errors.New("MongoDB Runner binding has invalid coordinates")
	}
	return row.Value, err
}

// runnerAutoPolicyCurrent checks the policy generation and the exact still-published binding.
func (s *Store) runnerAutoPolicyCurrent(ctx context.Context, project projectState, agent string, version int64, target storage.DispatchBinding) (bool, error) {
	p := project.RunnerPolicy
	if p == nil || !p.Value.Enabled || p.Version != version || p.Value.AgentID != agent ||
		p.Value.Project != project.ID.Project || p.Value.BindingID != target.ID ||
		p.Value.BindingVersion != target.Version || p.Platform != target.BaseURL {
		return false, nil
	}
	return s.runnerBindingCurrent(ctx, project.ID, target)
}

func (s *Store) runnerBindingCurrent(ctx context.Context, project projectID, target storage.DispatchBinding) (bool, error) {
	binding, err := s.readRunnerBindingByID(ctx, project, target.ID)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return false, nil
	}
	return err == nil && binding.Enabled && binding == target, err
}

// scheduledRunnerCredential selects the newest live project-wide REST credential.
func (s *Store) scheduledRunnerCredential(ctx context.Context, project projectID, agent string) (credentialID, error) {
	var token struct {
		ID credentialID `bson:"_id"`
	}
	filter := bson.D{{Key: "_id.tenant", Value: project.Tenant}, {Key: "project", Value: project.Project},
		{Key: "actor", Value: agent}, {Key: "active", Value: true},
		{Key: "channel", Value: bson.D{{Key: "$in", Value: bson.A{storage.CredentialChannelBoth, storage.CredentialChannelREST}}}},
		{Key: "policy", Value: bson.D{{Key: "$in", Value: bson.A{"", nil}}}},
		{Key: "expires_at", Value: bson.D{{Key: "$type", Value: "date"}}},
		{Key: "$expr", Value: bson.D{{Key: "$gt", Value: bson.A{"$expires_at", "$$NOW"}}}}}
	query := options.FindOne().SetProjection(bson.D{{Key: "_id", Value: 1}}).
		SetSort(bson.D{{Key: "generation", Value: -1}})
	err := s.db.Collection(credentialCollection).FindOne(ctx, filter, query).Decode(&token)
	if err == nil && (token.ID.Tenant != project.Tenant || !storage.ValidSHA256(token.ID.Digest)) {
		err = errors.New("MongoDB automatic Runner credential has invalid coordinates")
	}
	return token.ID, err
}

// runnerSchedulingActor applies the same channel and grant checks as manual starts.
func (s *Store) runnerSchedulingActor(ctx context.Context, project projectID, token credentialID, agent string, lookup authorityLookup) (storage.RuntimeActor, error) {
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	ctx = storage.WithCredentialRequestChannel(ctx, storage.CredentialChannelREST)
	actor, err := lookupRuntimeActorByDigest(ctx, token, project.Project, lookup, false)
	if err == nil && (actor.ID != agent || !canDispatchRunner(actor)) {
		err = fault("FORBIDDEN", "Worker permission is required for this project.")
	}
	return actor, err
}

// schedulingAuthorizationError coalesces absent and ineligible policy targets.
func schedulingAuthorizationError(err error) error {
	if err == nil || errors.Is(err, mongo.ErrNoDocuments) || lostAuthority(err) {
		return fault("FORBIDDEN", "An enabled binding and an active write Agent in this project are required.")
	}
	return err
}
