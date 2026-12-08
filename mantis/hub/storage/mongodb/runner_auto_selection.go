// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"crypto/rand"
	"errors"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"mantis.local/mantis/hub/storage"
)

// AutomaticRunnerWork discovers projects with work and a currently usable policy.
// Reservation rechecks every condition under the project fence.
func (s *Store) AutomaticRunnerWork(ctx context.Context, tenant, platform, afterProject string) ([]storage.AutomaticRunnerWork, error) {
	if !identifier.MatchString(tenant) || !validRunnerEndpoint(platform) ||
		(afterProject != "" && !identifier.MatchString(afterProject)) {
		return nil, fault("VALIDATION", "Supply a valid tenant, Runner platform and project cursor.")
	}
	filter := bson.D{{Key: "_id.tenant", Value: tenant}, {Key: "runner_policy.platform", Value: platform},
		{Key: "runner_policy.value.enabled", Value: true}, {Key: "_id.project", Value: bson.D{{Key: "$gt", Value: afterProject}}}}
	query := options.Find().SetSort(bson.D{{Key: "_id.project", Value: 1}}).
		SetProjection(bson.D{{Key: "_id", Value: 1}, {Key: "runner_policy", Value: 1}}).SetBatchSize(runnerOutboxPage)
	cursor, err := s.db.Collection(projectCollection).Find(ctx, filter, query)
	if err != nil {
		return nil, probeError(ctx, "MongoDB could not discover automatic Runner projects")
	}
	defer func() { _ = cursor.Close(ctx) }()
	jobs := make([]storage.AutomaticRunnerWork, 0, runnerOutboxPage)
	for len(jobs) < runnerOutboxPage && cursor.Next(ctx) {
		var project projectState
		if err := cursor.Decode(&project); err != nil || project.ID.Tenant != tenant ||
			!identifier.MatchString(project.ID.Project) || project.RunnerPolicy == nil {
			return nil, errors.New("MongoDB automatic Runner project has invalid coordinates")
		}
		job, err := s.discoverAutomaticRunnerJob(ctx, project, platform)
		if err != nil {
			return nil, probeError(ctx, "MongoDB could not discover automatic Runner work")
		}
		if job != nil {
			jobs = append(jobs, *job)
		}
	}
	if err := cursor.Err(); err != nil {
		return nil, probeError(ctx, "MongoDB could not finish scanning automatic Runner projects")
	}
	return jobs, nil
}

func (s *Store) discoverAutomaticRunnerJob(ctx context.Context, project projectState, platform string) (*storage.AutomaticRunnerWork, error) {
	policy := project.RunnerPolicy
	if policy.Value.Project != project.ID.Project || !policy.Value.Enabled || policy.Platform != platform ||
		!identifier.MatchString(policy.Value.BindingID) || !identifier.MatchString(policy.Value.AgentID) || policy.Version < 1 {
		return nil, errors.New("MongoDB automatic Runner policy has invalid coordinates")
	}
	binding, err := s.readRunnerBindingByID(ctx, project.ID, policy.Value.BindingID)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return nil, nil
	}
	if err != nil || !binding.Enabled || binding.Version != policy.Value.BindingVersion || binding.BaseURL != platform {
		return nil, err
	}
	pending, err := s.hasPendingAutomaticRunnerDispatch(ctx, project.ID)
	if err != nil || pending {
		return nil, err
	}
	onlyID := options.FindOne().SetProjection(bson.D{{Key: "_id", Value: 1}})
	err = s.db.Collection(taskCollection).FindOne(ctx, claimQueueFilter(project.ID), onlyID).Err()
	if errors.Is(err, mongo.ErrNoDocuments) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	token, err := s.scheduledRunnerCredential(ctx, project.ID, policy.Value.AgentID)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if _, err := s.runnerSchedulingActor(ctx, project.ID, token, policy.Value.AgentID, s.readAuthority); err != nil {
		if lostAuthority(err) {
			return nil, nil
		}
		return nil, err
	}
	key := storage.ProjectKey{Tenant: project.ID.Tenant, Project: project.ID.Project}
	return &storage.AutomaticRunnerWork{ProjectKey: key, Target: binding, AgentID: policy.Value.AgentID, PolicyVersion: policy.Version}, nil
}

// ReserveAutomaticRunnerDispatch commits the lease, its Runner occupation and
// the outbox entry together. A stale discovery result can safely be skipped.
func (s *Store) ReserveAutomaticRunnerDispatch(ctx context.Context, job storage.AutomaticRunnerWork) (storage.RunnerDispatchRef, error) {
	var empty storage.RunnerDispatchRef
	if !validProjectKey(job.ProjectKey) || !identifier.MatchString(job.AgentID) || job.AgentID == "owner" ||
		job.PolicyVersion < 1 || !job.Target.Enabled || job.Target.Project != job.Project || job.Target.Version < 1 ||
		!identifier.MatchString(job.Target.ID) || !validRunnerEndpoint(job.Target.BaseURL) {
		return empty, fault("VALIDATION", "Supply a valid automatic Runner project, policy and target.")
	}
	ref := storage.RunnerDispatchRef{ProjectKey: job.ProjectKey, RequestID: "auto_" + rand.Text()}
	key := keyForProject(job.ProjectKey)
	out, err := runTenantMutation(ctx, s, key, ref.RequestID, func(ctx context.Context) (storage.RunnerDispatchRef, error) {
		token, err := s.scheduledRunnerCredential(ctx, key, job.AgentID)
		if errors.Is(err, mongo.ErrNoDocuments) {
			return empty, nil
		}
		if err != nil {
			return empty, err
		}
		if _, err := s.runnerSchedulingActor(ctx, key, token, job.AgentID, s.fence); err != nil {
			if lostAuthority(err) {
				return empty, nil
			}
			return empty, err
		}
		project, err := s.fenceLeaseProject(ctx, job.ProjectKey)
		if err != nil {
			return empty, err
		}
		if _, err := s.workerCredentialDeadlineDigest(ctx, project, token.Digest); err != nil {
			if lostAuthority(err) {
				return empty, nil
			}
			return empty, err
		}
		allowed, err := s.runnerAutoPolicyCurrent(ctx, project, job.AgentID, job.PolicyVersion, job.Target)
		if err != nil || !allowed {
			return empty, err
		}
		pending, err := s.hasPendingAutomaticRunnerDispatch(ctx, key)
		if err != nil || pending {
			return empty, err
		}
		task, err := s.selectClaimTask(ctx, storage.TaskClaimCommand{ProjectKey: job.ProjectKey}, &project, job.AgentID)
		if err != nil || task == nil {
			return empty, err
		}
		lease, err := s.issueLease(ctx, &project, *task, job.AgentID, ref.RequestID)
		if err != nil {
			return empty, err
		}
		_, err = s.insertRunnerDispatch(ctx, project, runnerRefID(ref), *lease, job.Target,
			task.Value.Title, token.Digest, digestCredential(ref.RequestID), job.PolicyVersion)
		return ref, err
	})
	var uncertain *storage.TaskClaimError
	if !errors.As(err, &uncertain) || uncertain.Code != "COMMIT_UNKNOWN" || ctx.Err() != nil {
		return out, err
	}
	confirmed, found, _ := confirmRunnerCommit(ctx, s, func(snapshot context.Context) (storage.RunnerDispatchRef, bool, error) {
		row, err := s.readRunnerDispatch(snapshot, runnerRefID(ref))
		if errors.Is(err, mongo.ErrNoDocuments) {
			return empty, false, nil
		}
		if err != nil {
			return empty, false, err
		}
		matches := row.Value.Automatic && row.Agent == job.AgentID && row.AutoPolicyVersion == job.PolicyVersion &&
			row.Fingerprint == digestCredential(ref.RequestID) && row.Value.Target != nil && *row.Value.Target == job.Target
		return ref, matches, nil
	})
	if !found {
		return empty, uncertain
	}
	return confirmed, nil
}

func (s *Store) hasPendingAutomaticRunnerDispatch(ctx context.Context, project projectID) (bool, error) {
	filter := append(projectTaskFilter(project), bson.E{Key: "value.automatic", Value: true},
		bson.E{Key: "$or", Value: bson.A{
			bson.D{{Key: "value.status", Value: bson.D{{Key: "$in", Value: bson.A{"submitting", "unresolved", "running"}}}}},
			bson.D{{Key: "value.releasepending", Value: true}},
		}})
	query := options.FindOne().SetProjection(bson.D{{Key: "_id", Value: 1}})
	err := s.db.Collection(runnerDispatchCollection).FindOne(ctx, filter, query).Err()
	if errors.Is(err, mongo.ErrNoDocuments) {
		return false, nil
	}
	return err == nil, err
}
