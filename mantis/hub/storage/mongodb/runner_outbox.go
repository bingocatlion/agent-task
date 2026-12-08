// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"crypto/rand"
	"errors"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"mantis.local/mantis/hub/storage"
)

const (
	runnerOutboxLease        = 15 * time.Second
	runnerOutboxPage         = 64
	runnerClaimCleanupBudget = 2 * time.Second
	runnerCommitReadBudget   = 250 * time.Millisecond
	runnerCommitReadInterval = 10 * time.Millisecond
)

// PendingRunnerDispatches returns due work for the configured platform only.
func (s *Store) PendingRunnerDispatches(ctx context.Context, tenant, platform string) ([]storage.RunnerDispatchRef, error) {
	if !identifier.MatchString(tenant) || !validRunnerEndpoint(platform) {
		return nil, fault("VALIDATION", "Supply a valid tenant and Runner platform.")
	}
	filter := bson.D{{Key: "_id.tenant", Value: tenant}, {Key: "value.target.baseurl", Value: platform},
		{Key: "work.until", Value: bson.D{{Key: "$type", Value: "date"}}},
		{Key: "$expr", Value: bson.D{{Key: "$lte", Value: bson.A{"$work.until", "$$NOW"}}}}}
	query := options.Find().SetProjection(bson.D{{Key: "_id", Value: 1}}).SetLimit(runnerOutboxPage).
		SetSort(bson.D{{Key: "work.until", Value: 1}, {Key: "_id.project", Value: 1}, {Key: "_id.request", Value: 1}})
	rows, err := findRuntimeRows[runnerDispatch](ctx, s.db.Collection(runnerDispatchCollection), filter, query)
	if err != nil {
		return nil, err
	}
	out := make([]storage.RunnerDispatchRef, 0, len(rows))
	for _, row := range rows {
		ref := storage.RunnerDispatchRef{ProjectKey: storage.ProjectKey{Tenant: tenant, Project: row.ID.Scope.Project}, RequestID: row.ID.Request}
		if row.ID.Scope.Tenant != tenant || !validRunnerRef(ref) {
			return nil, errors.New("MongoDB Runner outbox contains invalid coordinates")
		}
		out = append(out, ref)
	}
	return out, nil
}

// lockRunnerDispatch holds the requesting identity and project fences used by
// ordinary claims. Lost authority prevents starts but still allows reconciliation.
func (s *Store) lockRunnerDispatch(ctx context.Context, ref storage.RunnerDispatchRef) (runnerDispatch, projectState, bool, error) {
	row, err := s.requireRunnerDispatch(ctx, runnerRefID(ref))
	if err != nil {
		return row, projectState{}, false, err
	}
	id := credentialID{Tenant: ref.Tenant, Digest: row.CredentialDigest}
	authority := storage.WithCredentialRequestChannel(storage.WithCredentialOperation(ctx, storage.CredentialOperation{}), storage.CredentialChannelREST)
	actor, authErr := lookupRuntimeActorByDigest(authority, id, ref.Project, s.fence, false)
	if authErr != nil && !lostAuthority(authErr) {
		return row, projectState{}, false, authErr
	}
	project, err := s.fenceLeaseProject(ctx, ref.ProjectKey)
	if err != nil {
		return row, project, false, err
	}
	authorized := authErr == nil && actor.ID == row.Agent && canDispatchRunner(actor)
	if authorized {
		_, err := s.workerCredentialDeadlineDigest(ctx, project, row.CredentialDigest)
		if err != nil && !lostAuthority(err) {
			return row, project, false, err
		}
		authorized = err == nil
	}
	return row, project, authorized, nil
}

// ClaimRunnerDispatch leases one actionable or reconcilable outbox row.
func (s *Store) ClaimRunnerDispatch(ctx context.Context, platform string, ref storage.RunnerDispatchRef) (storage.RunnerDispatchWork, error) {
	var empty storage.RunnerDispatchWork
	if !validRunnerRef(ref) || !validRunnerEndpoint(platform) {
		return empty, fault("VALIDATION", "Supply a valid Runner dispatch and platform.")
	}
	claim := "outbox_" + rand.Text()
	apply := func(ctx context.Context, recoverOnly bool) (storage.RunnerDispatchWork, error) {
		row, project, authorized, err := s.lockRunnerDispatch(ctx, ref)
		out := storage.RunnerDispatchWork{Dispatch: row.Value}
		if err != nil || row.Value.Terminal() || row.Value.Target.BaseURL != platform {
			return out, err
		}
		if row.Work == nil {
			return empty, errors.New("MongoDB open Runner dispatch is missing outbox work")
		}
		if recoverOnly {
			// Recover only the original unexpired claim from the new primary snapshot.
			if !ownsRunnerWork(row.Work, claim, project.LeaseClock) {
				return empty, nil
			}
		} else if row.Work.Until.After(project.LeaseClock) {
			out.Dispatch.Reconciling = true
			return out, nil
		}
		task, err := s.readClaimTask(ctx, project.ID, row.Value.TaskID)
		if err != nil {
			return empty, err
		}
		out.CanAdvance = authorized && row.ownsTask(task) && heldBy(task.Value, row.Agent, project.LeaseClock) && !row.Value.CancelRequested
		out.ClaimID = claim
		if recoverOnly {
			return out, nil
		}
		row.Work.ClaimDigest = digestCredential(claim)
		row.Work.Until = project.LeaseClock.Add(runnerOutboxLease)
		return out, s.saveRunnerDispatch(ctx, row)
	}
	out, err := runTenantMutation(ctx, s, keyForProject(ref.ProjectKey), ref.RequestID, func(ctx context.Context) (storage.RunnerDispatchWork, error) {
		return apply(ctx, false)
	})
	var uncertain *storage.TaskClaimError
	if !errors.As(err, &uncertain) || uncertain.Code != "COMMIT_UNKNOWN" {
		return out, err
	}
	if ctx.Err() != nil {
		// The caller will never take ownership of a claim returned after cancellation.
		// Clear only this call's newly generated claim, even if its commit succeeded.
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), runnerClaimCleanupBudget)
		defer cancel()
		if releaseErr := s.ReleaseRunnerDispatch(cleanup, ref, claim); releaseErr != nil {
			return empty, errors.Join(uncertain, releaseErr)
		}
		return empty, uncertain
	}
	recovered, confirmed, _ := confirmRunnerCommit(ctx, s, func(snapshot context.Context) (storage.RunnerDispatchWork, bool, error) {
		work, err := apply(snapshot, true)
		return work, work.ClaimID != "", err
	})
	if !confirmed {
		return empty, uncertain
	}
	return recovered, nil
}

func ownsRunnerWork(work *runnerWork, claim string, now time.Time) bool {
	return work != nil && work.ClaimDigest == digestCredential(claim) && work.Until.After(now)
}

// MayStartRunnerDispatch rechecks the current reservation immediately before creation.
func (s *Store) MayStartRunnerDispatch(ctx context.Context, platform string, ref storage.RunnerDispatchRef, claim string) (bool, error) {
	if !validRunnerRef(ref) || !validRunnerEndpoint(platform) || !identifier.MatchString(claim) {
		return false, fault("VALIDATION", "Supply a valid Runner dispatch and outbox claim.")
	}
	return runTenantMutation(ctx, s, keyForProject(ref.ProjectKey), "", func(ctx context.Context) (bool, error) {
		row, project, authorized, err := s.lockRunnerDispatch(ctx, ref)
		if err != nil || !authorized || row.Value.CancelRequested || row.Value.Target.BaseURL != platform ||
			row.Value.Terminal() || row.Value.RunID != "" || !ownsRunnerWork(row.Work, claim, project.LeaseClock) {
			return false, err
		}
		// Automatic work also needs a current persisted scheduling policy.
		if row.Value.Automatic {
			allowed, err := s.runnerAutoPolicyCurrent(ctx, project, row.Agent, row.AutoPolicyVersion, *row.Value.Target)
			if err != nil || !allowed {
				return false, err
			}
		} else {
			allowed, err := s.runnerBindingCurrent(ctx, project.ID, *row.Value.Target)
			if err != nil || !allowed {
				return false, err
			}
		}
		task, err := s.readClaimTask(ctx, project.ID, row.Value.TaskID)
		return err == nil && row.ownsTask(task) && heldBy(task.Value, row.Agent, project.LeaseClock), err
	})
}

// ReleaseRunnerDispatch clears only the caller's outbox lease, leaving the task occupied.
func (s *Store) ReleaseRunnerDispatch(ctx context.Context, ref storage.RunnerDispatchRef, claim string) error {
	if !validRunnerRef(ref) || !identifier.MatchString(claim) {
		return fault("VALIDATION", "Supply a valid Runner dispatch and outbox claim.")
	}
	filter := bson.D{{Key: "_id", Value: runnerRefID(ref)}, {Key: "work.claim_digest", Value: digestCredential(claim)}}
	update := bson.D{{Key: "$unset", Value: bson.D{{Key: "work.claim_digest", Value: ""}}},
		{Key: "$currentDate", Value: bson.D{{Key: "work.until", Value: true}}}}
	_, err := runTenantMutation(ctx, s, keyForProject(ref.ProjectKey), ref.RequestID, func(ctx context.Context) (bool, error) {
		_, err := s.db.Collection(runnerDispatchCollection).UpdateOne(ctx, filter, update)
		return err == nil, err
	})
	var uncertain *storage.TaskClaimError
	if !errors.As(err, &uncertain) || uncertain.Code != "COMMIT_UNKNOWN" || ctx.Err() != nil {
		return err
	}
	_, released, _ := confirmRunnerCommit(ctx, s, func(snapshot context.Context) (struct{}, bool, error) {
		err := s.db.Collection(runnerDispatchCollection).FindOne(snapshot, filter).Err()
		if errors.Is(err, mongo.ErrNoDocuments) {
			return struct{}{}, true, nil
		}
		return struct{}{}, false, err
	})
	if !released {
		return uncertain
	}
	return nil
}

// An unknown commit reply can arrive before the original write becomes visible
// to majority reads. Only retry the read, from a fresh snapshot each time.
func confirmRunnerCommit[T any](ctx context.Context, s *Store, read func(context.Context) (T, bool, error)) (T, bool, error) {
	var empty T
	ctx, cancel := context.WithTimeout(ctx, runnerCommitReadBudget)
	defer cancel()
	ticker := time.NewTicker(runnerCommitReadInterval)
	defer ticker.Stop()
	for ctx.Err() == nil {
		value, found, err := readRunnerCommitSnapshot(ctx, s, read)
		if found || err != nil {
			return value, found, err
		}
		select {
		case <-ctx.Done():
			return empty, false, ctx.Err()
		case <-ticker.C:
		}
	}
	return empty, false, ctx.Err()
}

func readRunnerCommitSnapshot[T any](ctx context.Context, s *Store, read func(context.Context) (T, bool, error)) (T, bool, error) {
	type confirmation struct {
		value T
		found bool
	}
	result, err := runReadSnapshot(ctx, s.db.Client(), func(snapshot context.Context) (confirmation, error) {
		value, found, err := read(snapshot)
		return confirmation{value: value, found: found}, err
	})
	return result.value, result.found, err
}

func (s *Store) saveRunnerDispatch(ctx context.Context, row runnerDispatch) error {
	result, err := s.db.Collection(runnerDispatchCollection).ReplaceOne(ctx, bson.D{{Key: "_id", Value: row.ID}}, row)
	if err == nil && result.MatchedCount != 1 {
		err = errors.New("MongoDB fenced Runner dispatch is missing")
	}
	return err
}
