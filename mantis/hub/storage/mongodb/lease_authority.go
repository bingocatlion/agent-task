// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"crypto/subtle"
	"errors"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"mantis.local/mantis/hub/storage"
)

// fenceWorkerProject locks authorization before the project and checks expiry at the project clock.
func (s *Store) fenceWorkerProject(ctx context.Context, key storage.ProjectKey, credential string) (storage.RuntimeActor, projectState, time.Time, error) {
	return s.authorizeLeaseWorker(ctx, key, credential, s.readOnlyTransaction(ctx))
}

// authorizeLeaseWorker always fences live credential, identity and grant for writes.
// The project is read without an update when the operation cannot publish an event.
func (s *Store) authorizeLeaseWorker(ctx context.Context, key storage.ProjectKey, credential string, readProjectOnly bool) (storage.RuntimeActor, projectState, time.Time, error) {
	if credential == "" {
		return storage.RuntimeActor{}, projectState{}, time.Time{}, fault("UNAUTHORIZED", "An active Agent credential is required.")
	}
	var token credentialAuthority
	id := credentialID{Tenant: key.Tenant, Digest: digestCredential(credential)}
	actor, err := resolveRuntimeActorByDigest(ctx, id, key.Project, s.fence, false, &token)
	if err != nil {
		return actor, projectState{}, time.Time{}, err
	}
	if actor.Owner || actor.Reviewer || (actor.Scope != "write" && actor.Scope != "admin") {
		return actor, projectState{}, time.Time{}, fault("FORBIDDEN", "Worker permission is required for this project.")
	}
	project, err := s.loadLeaseProject(ctx, key, readProjectOnly)
	if err != nil {
		return actor, project, time.Time{}, err
	}
	// The fenced token is already in this snapshot. Compare its BSON ceiling
	// against the later project clock before restoring its exact expiry.
	if !s.writeAdmission && token.Expires.IsZero() {
		expiry, err := s.workerCredentialDeadlineDigest(ctx, project, id.Digest)
		return actor, project, expiry, err
	}
	if !token.Expires.After(project.LeaseClock) {
		return actor, project, time.Time{}, missingAuthority(mongo.ErrNoDocuments)
	}
	expiry, err := exactAuthorityTime(token.Expires, token.ExpiresBeforeMillisecond)
	return actor, project, expiry, err
}

// workerCredentialDeadline checks a previously fenced non-Owner token against the project clock.
func (s *Store) workerCredentialDeadline(ctx context.Context, project projectState, credential string) (time.Time, error) {
	return s.workerCredentialDeadlineDigest(ctx, project, digestCredential(credential))
}

func (s *Store) workerCredentialDeadlineDigest(ctx context.Context, project projectState, digest string) (time.Time, error) {
	token := credentialID{Tenant: project.ID.Tenant, Digest: digest}
	var record credentialDocument
	query := options.FindOne().SetProjection(bson.D{{Key: "expires_at", Value: 1}, {Key: expiryBeforeMillisField, Value: 1}})
	err := s.db.Collection(credentialCollection).FindOne(ctx, bson.D{
		{Key: "_id", Value: token}, {Key: "expires_at", Value: bson.D{{Key: "$gt", Value: project.LeaseClock}}},
	}, query).Decode(&record)
	if err != nil {
		return time.Time{}, missingAuthority(err)
	}
	return exactAuthorityTime(record.Expires, record.ExpiresBeforeMillisecond)
}

// validateTaskAccess checks the address and presence of an Agent credential before a transaction.
func validateTaskAccess(in storage.TaskAccess) error {
	if !identifier.MatchString(in.Tenant) || !identifier.MatchString(in.Project) || !identifier.MatchString(in.TaskID) {
		return fault("VALIDATION", "Supply a valid project and task ID.")
	}
	if in.Credential == "" {
		return fault("UNAUTHORIZED", "An active Agent credential is required.")
	}
	return nil
}

// loadHeldTask treats a missing task like any other invalid lease.
func (s *Store) loadHeldTask(ctx context.Context, project projectState, id string) (taskDocument, error) {
	row, err := s.readClaimTask(ctx, project.ID, id)
	var domain *storage.TaskClaimError
	if errors.As(err, &domain) && domain.Code == "NOT_FOUND" {
		return taskDocument{}, leaseLost()
	}
	return row, err
}

// heldBy checks current lease authority against the same database clock used by the reaper.
func heldBy(row storage.RuntimeTask, actor string, now time.Time) bool {
	return row.Status == "doing" && row.Holder == actor && row.Generation > 0 &&
		row.LeaseUntil != nil && row.LeaseUntil.After(now)
}

// activeLease requires the token digest and the specified generation, when supplied.
func activeLease(task taskDocument, actor, token string, generation int64, now time.Time) bool {
	return heldBy(task.Value, actor, now) && (generation == 0 || task.Value.Generation == generation) && token != "" &&
		subtle.ConstantTimeCompare([]byte(task.ClaimDigest), []byte(digestCredential(token))) == 1
}

// extendLease never shortens a deadline already recorded by a later heartbeat.
func extendLease(row *storage.RuntimeTask, now time.Time) {
	candidate := now.Add(storage.DefaultTaskLease)
	if candidate.After(*row.LeaseUntil) {
		row.LeaseUntil = &candidate
	}
}

// leaseResponse copies the current lease and checkpoint for the authorized caller.
func leaseResponse(row storage.RuntimeTask, token string) *storage.TaskLease {
	return &storage.TaskLease{TaskID: row.ID, AgentID: row.Holder, Token: token, Attempt: row.Attempt, Version: row.Version,
		LeaseGeneration: row.Generation, LeaseUntil: row.LeaseUntil.UTC(), Checkpoint: row.Checkpoint}
}
