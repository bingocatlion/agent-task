// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"errors"
	"math"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"mantis.local/mantis/hub/storage"
)

type taskRecovery struct {
	Digest     string             `bson:"digest"`
	Agent      string             `bson:"agent"`
	Generation int64              `bson:"generation"`
	GrantEpoch int64              `bson:"grant_epoch"`
	Expires    time.Time          `bson:"expires_at"`
	Result     *storage.TaskLease `bson:"result,omitempty"`
}

// PrepareResume issues a ticket without a retry identifier.
func (s *Store) PrepareResume(ctx context.Context, in storage.TaskAccess, generation int64) (storage.TaskRecoveryTicket, error) {
	return s.PrepareResumeWithReceipt(ctx, storage.TaskRecoveryPreparation{TaskAccess: in, LeaseGeneration: generation})
}

// PrepareResumeWithReceipt issues a ticket bounded by the lease and credential.
func (s *Store) PrepareResumeWithReceipt(ctx context.Context, in storage.TaskRecoveryPreparation) (storage.TaskRecoveryTicket, error) {
	if err := validateTaskAccess(in.TaskAccess); err != nil {
		return storage.TaskRecoveryTicket{}, err
	}
	if in.LeaseGeneration <= 0 {
		return storage.TaskRecoveryTicket{}, fault("VALIDATION", "The current lease generation is required.")
	}
	ctx = storage.WithTaskCredentialOperation(ctx, in.Project, in.TaskID, storage.CredentialTaskResume)
	bearer := storage.TaskRecoveryPrefix + rand.Text()
	scope := keyForProject(in.ProjectKey)
	prepare := func(ctx context.Context, recoveryOnly bool) (storage.TaskRecoveryTicket, error) {
		actor, project, expiry, err := s.fenceWorkerProject(ctx, in.ProjectKey, in.Credential)
		if err != nil {
			return storage.TaskRecoveryTicket{}, err
		}
		return in.Record(ctx, credentialReceipts{s, in.Tenant}, actor.ID, digestCredential(in.Credential), storage.ClaimReceiptKey(in.Credential),
			func(prior storage.TaskRecoveryTicket) (bool, error) {
				return s.currentRecoveryTicket(ctx, in, project, actor.ID, prior.Token)
			}, func() (storage.TaskRecoveryTicket, error) {
				if recoveryOnly {
					return storage.TaskRecoveryTicket{}, errMutationReceiptUnconfirmed
				}
				return s.issueRecoveryTicket(ctx, in, project, actor.ID, bearer, expiry)
			})
	}
	if in.RequestID != "" {
		return runTenantMutationWithContendedReceipt(ctx, s, scope, in.RequestID, prepare)
	}
	out, err := runTenantMutation(ctx, s, scope, "prepare-resume", func(ctx context.Context) (storage.TaskRecoveryTicket, error) {
		return prepare(ctx, false)
	})
	var domain *storage.TaskClaimError
	if errors.As(err, &domain) && domain.Code == "COMMIT_UNKNOWN" {
		return storage.TaskRecoveryTicket{}, fault("COMMIT_UNKNOWN", "The recovery ticket could not be confirmed. Request a new ticket.")
	}
	return out, err
}

// currentRecoveryTicket verifies the same grant and original lease still own the saved digest.
func (s *Store) currentRecoveryTicket(ctx context.Context, in storage.TaskRecoveryPreparation, project projectState, agent, bearer string) (bool, error) {
	task, err := s.loadHeldTask(ctx, project, in.TaskID)
	if err != nil {
		var domain *storage.TaskClaimError
		if errors.As(err, &domain) && (domain.Code == "LEASE_LOST" || domain.Code == "NOT_FOUND") {
			return false, nil
		}
		return false, err
	}
	prior := task.Recovery
	if task.Runner != nil || !heldBy(task.Value, agent, project.LeaseClock) || task.Value.Generation != in.LeaseGeneration ||
		prior == nil || prior.Result != nil || prior.Generation != in.LeaseGeneration || prior.Agent != agent ||
		!prior.Expires.After(project.LeaseClock) || subtle.ConstantTimeCompare([]byte(prior.Digest), []byte(digestCredential(bearer))) != 1 {
		return false, nil
	}
	epoch, err := s.recoveryGrantEpoch(ctx, project.ID, agent)
	return prior.GrantEpoch == epoch, err
}

// issueRecoveryTicket writes the current digest and applicable event inside the fenced transaction.
func (s *Store) issueRecoveryTicket(ctx context.Context, in storage.TaskRecoveryPreparation, project projectState, agent, bearer string, expiry time.Time) (storage.TaskRecoveryTicket, error) {
	task, err := s.loadHeldTask(ctx, project, in.TaskID)
	if err != nil {
		return storage.TaskRecoveryTicket{}, err
	}
	if task.Runner != nil || !heldBy(task.Value, agent, project.LeaseClock) || task.Value.Generation != in.LeaseGeneration {
		return storage.TaskRecoveryTicket{}, leaseLost()
	}
	epoch, err := s.recoveryGrantEpoch(ctx, project.ID, agent)
	if err != nil {
		return storage.TaskRecoveryTicket{}, err
	}
	expires := project.LeaseClock.Add(storage.TaskRecoveryLifetime)
	for _, limit := range []time.Time{*task.Value.LeaseUntil, expiry} {
		if limit.Before(expires) {
			expires = limit
		}
	}
	ticket := taskRecovery{Digest: digestCredential(bearer), Agent: agent, Generation: in.LeaseGeneration, GrantEpoch: epoch, Expires: expires}
	result, err := s.db.Collection(taskCollection).UpdateByID(ctx, task.ID,
		bson.D{{Key: "$set", Value: bson.D{{Key: "recovery", Value: ticket}}}})
	if err != nil {
		return storage.TaskRecoveryTicket{}, err
	}
	if result.MatchedCount != 1 {
		return storage.TaskRecoveryTicket{}, leaseLost()
	}
	if in.RequestID != "" {
		if err := s.appendLeaseEvent(ctx, &project, task.Value.ID, agent, storage.TaskRecoveryPreparedEvent, task.Value.Status); err != nil {
			return storage.TaskRecoveryTicket{}, err
		}
	}
	return storage.TaskRecoveryTicket{Token: bearer, ExpiresAt: expires.UTC()}, nil
}

// Resume rotates the claim secret and returns the same result when the same ticket is retried.
func (s *Store) Resume(ctx context.Context, in storage.TaskAccess, bearer string) (*storage.TaskLease, error) {
	if err := validateTaskAccess(in); err != nil {
		return nil, err
	}
	if !strings.HasPrefix(bearer, storage.TaskRecoveryPrefix) || len(bearer) < 32 ||
		len(bearer) > 512 || strings.ContainsAny(bearer, " \r\n\t") {
		return nil, fault("VALIDATION", "A valid recovery credential is required.")
	}
	ctx = storage.WithTaskCredentialOperation(ctx, in.Project, in.TaskID, storage.CredentialTaskResume)
	digest := digestCredential(bearer)
	replacement := storage.ResumeTaskToken(bearer)
	return runTenantMutationWithContendedReceipt(ctx, s, keyForProject(in.ProjectKey), digest, func(ctx context.Context, recoveryOnly bool) (*storage.TaskLease, error) {
		actor, project, _, err := s.fenceWorkerProject(ctx, in.ProjectKey, in.Credential)
		if err != nil {
			return nil, err
		}
		task, err := s.loadHeldTask(ctx, project, in.TaskID)
		if err != nil {
			return nil, err
		}
		recovery := task.Recovery
		matches := recovery != nil && subtle.ConstantTimeCompare([]byte(recovery.Digest), []byte(digest)) == 1
		if recoveryOnly && (!matches || recovery.Result == nil) {
			return nil, errMutationReceiptUnconfirmed
		}
		if !matches || task.Runner != nil || !heldBy(task.Value, actor.ID, project.LeaseClock) || recovery.Agent != actor.ID ||
			!recovery.Expires.After(project.LeaseClock) {
			return nil, leaseLost()
		}
		epoch, err := s.recoveryGrantEpoch(ctx, project.ID, actor.ID)
		if err != nil {
			return nil, err
		}
		if recovery.GrantEpoch != epoch {
			return nil, leaseLost()
		}
		if recovery.Result != nil {
			return replayRecovery(task, actor.ID, replacement, project.LeaseClock)
		}
		return s.consumeRecovery(ctx, &project, task, actor.ID, replacement)
	})
}

// recoveryGrantEpoch reads the grant already locked by fenceWorkerProject.
func (s *Store) recoveryGrantEpoch(ctx context.Context, key projectID, agent string) (int64, error) {
	var grant struct {
		Epoch int64 `bson:"credential_epoch"`
	}
	id := grantID{Tenant: key.Tenant, Project: key.Project, Actor: agent}
	err := s.db.Collection(grantCollection).FindOne(ctx, bson.D{{Key: "_id", Value: id}, {Key: "active", Value: true}},
		options.FindOne().SetProjection(bson.D{{Key: "credential_epoch", Value: 1}})).Decode(&grant)
	if err != nil {
		return 0, missingAuthority(err)
	}
	if grant.Epoch < 0 {
		return 0, errors.New("MongoDB project grant has an invalid credential epoch")
	}
	// Before the recovery contract, project grants were created without an explicit epoch.
	return max(grant.Epoch, 1), nil
}

// replayRecovery reveals the reconstructed secret only while this exact recovered lease is current.
func replayRecovery(task taskDocument, agent, replacement string, now time.Time) (*storage.TaskLease, error) {
	prior := *task.Recovery.Result
	if task.Recovery.Generation == math.MaxInt64 || prior.LeaseGeneration != task.Recovery.Generation+1 ||
		prior.TaskID != task.Value.ID || prior.AgentID != agent || prior.Attempt != task.Value.Attempt || prior.Token != "" ||
		!activeLease(task, agent, replacement, prior.LeaseGeneration, now) {
		return nil, leaseLost()
	}
	prior.Token = replacement
	return &prior, nil
}

// consumeRecovery commits the rotation, redacted receipt, presence and event together.
func (s *Store) consumeRecovery(ctx context.Context, project *projectState, task taskDocument, agent, replacement string) (*storage.TaskLease, error) {
	row := &task.Value
	if row.Generation != task.Recovery.Generation || row.Generation == math.MaxInt64 || row.Version == math.MaxInt64 {
		return nil, leaseLost()
	}
	extendLease(row, project.LeaseClock)
	row.Generation++
	row.Version++
	task.ClaimDigest = digestCredential(replacement)
	out := leaseResponse(*row, replacement)
	durable := *out
	durable.Token = ""
	task.Recovery.Result = &durable
	if err := s.writeLeaseTask(ctx, task); err != nil {
		return nil, err
	}
	if err := s.updateWorkerPresence(ctx, *project, agent, "", ""); err != nil {
		return nil, err
	}
	if err := s.appendLeaseEvent(ctx, project, row.ID, agent, "task_resumed", row.Status); err != nil {
		return nil, err
	}
	return out, nil
}
