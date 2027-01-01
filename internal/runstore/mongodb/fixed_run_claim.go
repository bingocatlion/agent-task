// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

type fixedLeaseResult struct {
	rejected error
}

var errFixedClaimNeedsBucket = errors.New("first run claim needs its admission bucket")

// TryAcquireRunLease revalidates the first worker claim. The queue transition
// and worker claim may be handled by different instances, with a grant or
// Runner session change between them. Existing execution leases retain their
// normal recovery and control behavior.
func (r *FixedTargetLifecycle) TryAcquireRunLease(id, instanceID string, generation int, ttl time.Duration) error {
	if strings.TrimSpace(instanceID) == "" || ttl <= 0 {
		return runstore.ErrRunLeaseLost
	}
	lockBucket := false
	claim := func(ctx context.Context) (fixedLeaseResult, error) {
		var observed runSnapshot
		err := r.db.Collection(runSnapshots).FindOne(ctx, idFilter(id)).Decode(&observed)
		if errors.Is(err, mongo.ErrNoDocuments) {
			return fixedLeaseResult{}, errRunNotFound
		}
		if err != nil {
			return fixedLeaseResult{}, err
		}
		var policy dispatchAdmission
		var decisionErr error
		if needsFixedClaimAuthorization(observed) {
			run, err := observed.decodeHeader()
			if err != nil {
				return fixedLeaseResult{}, err
			}
			if lockBucket {
				if err := r.lockAdmissionBucket(ctx, observed.AdmissionBucket); err != nil {
					return fixedLeaseResult{}, err
				}
			}
			if r.settings.bucket(run.ExecutionContext.ExecutionRunnerID) != observed.AdmissionBucket {
				decisionErr = runstore.ErrRunTargetDenied
			} else {
				policy, decisionErr = r.fixedTargetAdmission(ctx, run, r.settings, nil)
			}
			if decisionErr != nil && !errors.Is(decisionErr, runstore.ErrRunDispatchForbidden) &&
				!errors.Is(decisionErr, runstore.ErrRunTargetDenied) && !errors.Is(decisionErr, runstore.ErrRunTargetUnavailable) {
				return fixedLeaseResult{}, decisionErr
			}
			if decisionErr == nil && !lockBucket && observed.FixedFirstClaim &&
				observed.LeaseState.Lease.Generation == 0 && (generation == 0 || generation == 1) &&
				observed.ParentRunID == "" && run.ExecutionContext.ParentRunID == "" && !isNestedRunID(id) {
				claimed, err := r.tryFixedFirstClaim(ctx, observed, instanceID, ttl, policy.RunnerSessionExpiresAt)
				if err != nil || claimed {
					return fixedLeaseResult{}, err
				}
				// A nonmatch can be an expired session or a legacy BSON
				// projection. Reuse the locked path to decide how to proceed.
			}
		}

		var childAttachment error
		if needsChildClaimAuthorization(observed) {
			child, err := decodeNativeChildHeader(observed)
			if err != nil {
				return fixedLeaseResult{}, err
			}
			childAttachment = r.checkStoredChildAttachment(ctx, child, true)
			if childAttachment != nil && !errors.Is(childAttachment, runstore.ErrRunChildConflict) {
				return fixedLeaseResult{}, childAttachment
			}
		}
		var locked runSnapshot
		if err := r.lockRun(ctx, id, nil, &locked); err != nil {
			return fixedLeaseResult{}, err
		}
		if locked.ParentRunID != "" && !isNestedRunID(locked.ID) && liveStatus(locked.LeaseState.Status) {
			return fixedLeaseResult{}, runstore.ErrRunChildConflict
		}
		if needsChildClaimAuthorization(locked) && !needsChildClaimAuthorization(observed) {
			return fixedLeaseResult{}, errWriteRace
		}
		now := locked.LeaseState.LeaseReadAt
		lease, err := runstore.Lease(locked.LeaseState.Lease).Acquire(locked.LeaseState.Status, instanceID, generation, now, ttl)
		if err != nil {
			return fixedLeaseResult{}, err
		}
		if needsChildClaimAuthorization(locked) && errors.Is(childAttachment, runstore.ErrRunChildConflict) {
			child, err := locked.decodeHeader()
			if err != nil {
				return fixedLeaseResult{}, err
			}
			if child.Generation == 0 {
				child.Status = "cancelled"
				return fixedLeaseResult{rejected: childAttachment}, r.settleQueuedHead(ctx, child, locked, "run.cancelled", "父 LOOP 已结束或子流程已被替换")
			}
			// A previous worker may have already sent tasks to the Runner.
			// The new worker uses the standard cancellation/drain path.
			if _, err := r.markDetachedChildCancel(ctx, child, locked); err != nil {
				return fixedLeaseResult{}, err
			}
		}
		if needsFixedClaimAuthorization(locked) {
			if !needsFixedClaimAuthorization(observed) || locked.AdmissionBucket != observed.AdmissionBucket {
				return fixedLeaseResult{}, errWriteRace
			}
			if decisionErr == nil && !policy.runnerSessionLiveAt(now) {
				decisionErr = runstore.ErrRunTargetUnavailable
			}
			if decisionErr != nil {
				if !lockBucket {
					// Releasing or requeueing changes quota. Retry from a
					// fresh snapshot with the bucket before the other locks.
					return fixedLeaseResult{}, errFixedClaimNeedsBucket
				}
				return fixedLeaseResult{rejected: decisionErr}, r.deferOrRejectFixedClaim(ctx, locked, decisionErr)
			}
		}
		update := setFields(bson.D{{Key: "lease", Value: persistedLease(lease)}, {Key: "fixed_first_claim", Value: false}})
		return fixedLeaseResult{}, r.updateRunLease(ctx, idFilter(id), update)
	}
	// Claiming a held slot changes its owner, not the slot count or FIFO.
	// Project and Runner write fences and the run lease still serialize
	// authorization and acquisition for every first claim.
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	result, err := transaction(ctx, r.db.Client(), claim)
	if errors.Is(err, errFixedClaimNeedsBucket) {
		lockBucket = true
		result, err = transaction(ctx, r.db.Client(), claim)
	}
	if err != nil {
		return err
	}
	return result.rejected
}

func (r *FixedTargetLifecycle) tryFixedFirstClaim(ctx context.Context, observed runSnapshot, instanceID string,
	ttl time.Duration, sessionExpiresAt *time.Time,
) (bool, error) {
	filter := append(idFilter(observed.ID), admissionFilter(observed.AdmissionBucket, "held")...)
	filter = append(filter,
		bson.E{Key: "status", Value: "running"},
		bson.E{Key: "fixed_first_claim", Value: true},
		bson.E{Key: "lease.generation", Value: 0},
		bson.E{Key: "lease.owner", Value: ""},
		bson.E{Key: "parent_run_id", Value: ""},
		bson.E{Key: "control.cancel", Value: false},
		bson.E{Key: "control.pause", Value: false},
	)
	if sessionExpiresAt != nil {
		// The Runner registry stores nanoseconds and MongoDB samples the
		// clock in milliseconds. Round the cutoff up to preserve a strict
		// comparison even when expiry falls between BSON timestamps.
		cutoff := sessionExpiresAt.Truncate(time.Millisecond)
		if cutoff.Before(*sessionExpiresAt) {
			cutoff = cutoff.Add(time.Millisecond)
		}
		filter = append(filter, bson.E{Key: "$expr", Value: bson.D{{Key: "$lt", Value: bson.A{"$$NOW", cutoff}}}})
	}
	// Lease.Acquire advances an unowned generation-0 run to generation 1.
	// Truncate TTL to BSON precision, as when encoding its computed expiry.
	lease := bson.D{
		{Key: "owner", Value: bson.D{{Key: "$literal", Value: instanceID}}},
		{Key: "generation", Value: 1},
		{Key: "until", Value: bson.D{{Key: "$add", Value: bson.A{"$$NOW", ttl.Milliseconds()}}}},
	}
	fields := append(runLeaseCommandFields(),
		bson.E{Key: "lease", Value: lease},
		bson.E{Key: "fixed_first_claim", Value: false},
	)
	result, err := r.db.Collection(runSnapshots).UpdateOne(ctx, filter, mongo.Pipeline{setFields(fields)})
	if err != nil {
		return false, err
	}
	return result.MatchedCount == 1, nil
}

func needsChildClaimAuthorization(snapshot runSnapshot) bool {
	return isNestedRunID(snapshot.ID) && liveStatus(snapshot.LeaseState.Status) &&
		(snapshot.Control == nil || !snapshot.Control.Cancel && !snapshot.Control.Pause)
}

func needsFixedClaimAuthorization(snapshot runSnapshot) bool {
	return validFixedBucket(snapshot.AdmissionBucket) && snapshot.AdmissionState == "held" &&
		snapshot.LeaseState.Status == "running" && (snapshot.FixedFirstClaim || snapshot.LeaseState.Lease.Generation == 0) &&
		snapshot.LeaseState.Lease.Owner == "" && (snapshot.Control == nil || !snapshot.Control.Cancel && !snapshot.Control.Pause)
}

func (r *FixedTargetLifecycle) deferOrRejectFixedClaim(ctx context.Context, snapshot runSnapshot, cause error) error {
	run, err := snapshot.decodeHeader()
	if err != nil {
		return err
	}
	if run.ExecutionContext.ExecutionPool == domain.ExecutionPoolProjectAuto &&
		(errors.Is(cause, runstore.ErrRunTargetDenied) || errors.Is(cause, runstore.ErrRunTargetUnavailable)) {
		run.Status, run.AdmissionState, run.ConcurrencyExempt = "queued", "queued", false
		ec := &run.ExecutionContext
		ec.ExecutionPinned = false
		ec.ExecutionRunnerID, ec.ExecutionMode, ec.RunnerWorkspaceLayout = "", "", ""
		run.WorkflowSnapshot.ExecutorDefaults = nil
		fields := bson.D{{Key: "admission_bucket", Value: projectAutoQueuePrefix + ec.ProjectID},
			{Key: "queue_kind", Value: domain.ExecutionPoolProjectAuto}, {Key: "fixed_first_claim", Value: false}}
		return r.commitQueueTransition(ctx, run, snapshot, fields,
			queueTransitionEvent{"execution.unbound", "原执行机器不可用或授权已撤销"},
			queueTransitionEvent{"run.queued", "重新等待项目共享执行机器，保留原排队顺序"})
	}
	if errors.Is(cause, runstore.ErrRunTargetUnavailable) {
		run.Status, run.AdmissionState = "queued", "queued"
		if run.QueueEnteredAt.IsZero() {
			run.QueueEnteredAt = run.CreatedAt
			if run.QueueEnteredAt.IsZero() {
				run.QueueEnteredAt = snapshot.LeaseState.LeaseReadAt
			}
		}
		return r.settleQueuedHead(ctx, run, snapshot, "run.queued", "执行机器会话不可用，保留原排队顺序")
	}
	message := "执行机器的项目授权已失效，运行未启动"
	if errors.Is(cause, runstore.ErrRunDispatchForbidden) {
		message = "项目执行权限已失效，运行未启动"
	}
	run.Status, run.AdmissionState = "failed", "unstarted"
	return r.settleQueuedHead(ctx, run, snapshot, domain.RunEventFailed, message)
}
