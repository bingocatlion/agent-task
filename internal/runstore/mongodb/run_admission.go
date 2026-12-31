// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func checkAdmissionPolicy(run domain.Run, policy dispatchAdmission) error {
	bucket := runstore.PlatformAdmissionBucketKey
	if policy.ConcurrencyExempt {
		bucket = runstore.RunnerAdmissionBucketKey(run.ExecutionContext.ExecutionRunnerID)
	}
	if policy.Limit < 0 || policy.Bucket != bucket {
		return errors.New("invalid MongoDB dispatch admission policy")
	}
	return nil
}

func (r *RunsRepo) lockAdmissionBucket(ctx context.Context, bucket string) error {
	// Serialize claimants before they inspect slots. If the transaction
	// snapshot predates a committed claim, this write conflicts and retries.
	increment := bson.D{{Key: "$inc", Value: bson.D{{Key: "version", Value: 1}}}}
	_, err := r.db.Collection(admissionGates).UpdateOne(ctx, idFilter(bucket), increment, options.UpdateOne().SetUpsert(true))
	if mongo.IsDuplicateKeyError(err) {
		return errWriteRace
	}
	return err
}

type fixedQueueDecision struct {
	policy    dispatchAdmission
	reject    string
	deferHead bool
}

type queueAdvance struct {
	claimedID string
	settledID string
}

const (
	maxRejectedQueueHeads     = 32
	maxFixedAdvancesPerBucket = 16
)

// PromoteQueuedRun claims the oldest eligible fixed-target run in the bucket.
// Each invalid head is settled in its own transaction so a failure later in
// the queue cannot roll back earlier decisions. Unavailable machines retain
// their place, and each call settles at most a bounded number of stale heads.
func (r *RunsRepo) PromoteQueuedRun(ctx context.Context, bucket string, settings FixedTargetSettings) (string, error) {
	if err := settings.validate(); err != nil {
		return "", err
	}
	if !validFixedBucket(bucket) {
		return "", errors.New("invalid MongoDB fixed-target admission bucket")
	}
	for range maxRejectedQueueHeads {
		result, err := r.advanceFixedQueuedHead(ctx, bucket, settings)
		if err != nil || result.settledID == "" {
			return result.claimedID, err
		}
	}
	return "", nil
}

func validFixedBucket(bucket string) bool {
	runnerID, private := strings.CutPrefix(bucket, "runner:")
	return bucket == runstore.PlatformAdmissionBucketKey || private && runnerID != "" && runnerID == strings.TrimSpace(runnerID)
}

func (r *RunsRepo) advanceFixedQueuedHead(ctx context.Context, bucket string, settings FixedTargetSettings) (queueAdvance, error) {
	return r.advanceQueuedHead(ctx, bucket, func(ctx context.Context, run domain.Run) (fixedQueueDecision, error) {
		// A changed pool must not silently assign the queued run to a
		// different quota bucket or target.
		if settings.bucket(run.ExecutionContext.ExecutionRunnerID) != bucket {
			return fixedQueueDecision{reject: "执行机器的分配已变更，运行未启动"}, nil
		}
		policy, err := r.fixedTargetAdmission(ctx, run, settings, nil)
		switch {
		case errors.Is(err, runstore.ErrRunDispatchForbidden):
			return fixedQueueDecision{reject: "项目执行权限已失效，运行未启动"}, nil
		case errors.Is(err, runstore.ErrRunTargetDenied):
			return fixedQueueDecision{reject: "执行机器的项目授权已失效，运行未启动"}, nil
		case errors.Is(err, runstore.ErrRunTargetUnavailable):
			return fixedQueueDecision{deferHead: true}, nil
		default:
			return fixedQueueDecision{policy: policy}, err
		}
	})
}

func (r *FixedTargetLifecycle) PromoteFixedQueuedRuns(ctx context.Context) (runstore.FixedQueueChanges, error) {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	var changed runstore.FixedQueueChanges
	var buckets []string
	filter := bson.D{{Key: "admission_state", Value: "queued"}}
	if err := r.db.Collection(runSnapshots).Distinct(ctx, "admission_bucket", filter).Decode(&buckets); err != nil {
		return changed, err
	}
	slices.Sort(buckets)
	var issue error
	for _, bucket := range buckets {
		if err := ctx.Err(); err != nil {
			return changed, errors.Join(issue, err)
		}
		if validAutoQueueBucket(bucket) {
			continue
		}
		if !validFixedBucket(bucket) {
			issue = errors.Join(issue, errors.New("invalid persisted fixed-target admission bucket"))
			continue
		}
		for range maxFixedAdvancesPerBucket {
			advance, err := r.advanceFixedQueuedHead(ctx, bucket, r.settings)
			if err != nil {
				issue = errors.Join(issue, fmt.Errorf("promote MongoDB admission bucket %q: %w", bucket, err))
				break
			}
			if advance.settledID != "" {
				changed.Settled = append(changed.Settled, advance.settledID)
			} else if advance.claimedID != "" {
				changed.Promoted = append(changed.Promoted, advance.claimedID)
			} else {
				break
			}
		}
	}
	return changed, issue
}

func (r *RunsRepo) advanceQueuedHead(ctx context.Context, bucket string,
	resolve func(context.Context, domain.Run) (fixedQueueDecision, error),
) (queueAdvance, error) {
	return transaction(ctx, r.db.Client(), func(ctx context.Context) (queueAdvance, error) {
		var zero queueAdvance
		oldest, err := r.oldestQueuedRun(ctx, bucket)
		if err != nil || oldest.ID == "" {
			return zero, err
		}
		// A sweep of an empty queue need not contend with dispatch. If
		// this snapshot contains a head, the bucket write still serializes
		// its decision against insertions and other promotions.
		if err := r.lockAdmissionBucket(ctx, bucket); err != nil {
			return zero, err
		}
		run, err := oldest.decodeHeader()
		if err != nil {
			return zero, err
		}
		decision, err := resolve(ctx, run)
		if err != nil || decision.deferHead {
			return zero, err
		}
		if decision.reject == "" {
			policy := decision.policy
			if err := checkAdmissionPolicy(run, policy); err != nil {
				return zero, err
			}
			if policy.Bucket != bucket || policy.ConcurrencyExempt != run.ConcurrencyExempt {
				return zero, errors.New("MongoDB dispatch admission bucket changed after queueing")
			}
			if policy.Limit > 0 {
				slots, err := r.db.Collection(runSnapshots).CountDocuments(ctx, admissionFilter(bucket, "held"),
					options.Count().SetLimit(int64(policy.Limit)))
				if err != nil || slots >= int64(policy.Limit) {
					return zero, err
				}
			}
		}

		// Cancellation takes only the run lock. Any change to the queue head
		// since this snapshot was taken conflicts here, before we claim a slot.
		var locked runSnapshot
		if err := r.lockRun(ctx, oldest.ID, nil, &locked); err != nil {
			return zero, err
		}
		if locked.LeaseState.Status != "queued" || locked.AdmissionState != "queued" || locked.AdmissionBucket != bucket {
			return zero, errWriteRace
		}
		if locked.LeaseState.Lease.Owner != "" || !locked.LeaseState.Lease.Until.IsZero() {
			return zero, errors.New("MongoDB queue head unexpectedly holds an execution lease")
		}
		if decision.reject != "" {
			run.Status, run.AdmissionState = "failed", "unstarted"
			return queueAdvance{settledID: run.ID}, r.settleQueuedHead(ctx, run, locked, domain.RunEventFailed, decision.reject)
		}
		if !decision.policy.runnerSessionLiveAt(locked.LeaseState.LeaseReadAt) {
			return zero, nil
		}
		run.Status, run.AdmissionState = "running", "held"
		return queueAdvance{claimedID: run.ID}, r.settleQueuedHead(ctx, run, locked, "run.started", "获得运行名额，开始执行")
	})
}

func (r *RunsRepo) settleQueuedHead(ctx context.Context, run domain.Run, locked runSnapshot, eventType, message string) error {
	return r.commitQueueTransition(ctx, run, locked, nil, queueTransitionEvent{eventType, message})
}

type queueTransitionEvent struct{ kind, message string }

func (r *RunsRepo) commitQueueTransition(ctx context.Context, run domain.Run, locked runSnapshot, extra bson.D, events ...queueTransitionEvent) error {
	run.Revision++
	run.UpdatedAt = locked.LeaseState.LeaseReadAt
	for offset, draft := range events {
		event := domain.RunEvent{ID: "admission-" + bson.NewObjectID().Hex(), RunID: run.ID,
			Type: draft.kind, Message: draft.message, Timestamp: run.UpdatedAt}
		entry, err := encodeEntry(run.ID, eventEntry, int64(locked.EventCount+offset), event.ID, event)
		if err != nil {
			return err
		}
		if _, err := r.db.Collection(runEntries).InsertOne(ctx, entry); err != nil {
			return fmt.Errorf("record MongoDB queue transition: %w", err)
		}
	}
	fields := bson.D{
		{Key: "write_revision", Value: run.Revision}, {Key: "event_count", Value: locked.EventCount + len(events)},
		{Key: "has_event_list", Value: true}, {Key: "queue_entered_at", Value: run.QueueEnteredAt},
	}
	if locked.LeaseState.Status == "queued" && run.Status == "running" {
		fields = append(fields, bson.E{Key: "fixed_first_claim", Value: true})
	}
	if err := r.writeSnapshot(ctx, run, append(fields, extra...)); err != nil {
		return err
	}
	return r.projectIssueTaskProgress(ctx, locked, run)
}

func (r *RunsRepo) oldestQueuedRun(ctx context.Context, bucket string) (runSnapshot, error) {
	snapshots := r.db.Collection(runSnapshots)
	ifDate := func(present bool) bson.D {
		return append(admissionFilter(bucket, "queued"), bson.E{
			Key: "queue_entered_at", Value: bson.D{{Key: "$exists", Value: present}},
		})
	}
	order := bson.D{{Key: "queue_entered_at", Value: 1}, {Key: "_id", Value: 1}}
	var oldest runSnapshot
	err := snapshots.FindOne(ctx, ifDate(true), options.FindOne().SetSort(order)).Decode(&oldest)
	if err != nil && !errors.Is(err, mongo.ErrNoDocuments) {
		return runSnapshot{}, err
	}

	// A version 1 run still carries its queue time inside the payload. Search
	// only that older subset and compare it with the indexed queue head.
	legacy, err := snapshots.Find(ctx, ifDate(false))
	if err != nil {
		return runSnapshot{}, err
	}
	defer legacy.Close(ctx)
	for legacy.Next(ctx) {
		var candidate runSnapshot
		if err := legacy.Decode(&candidate); err != nil {
			return runSnapshot{}, err
		}
		run, err := candidate.decodeHeader()
		if err != nil {
			return runSnapshot{}, err
		}
		candidate.QueueEnteredAt = run.QueueEnteredAt.Truncate(time.Millisecond)
		if oldest.ID == "" || candidate.QueueEnteredAt.Before(oldest.QueueEnteredAt) ||
			candidate.QueueEnteredAt.Equal(oldest.QueueEnteredAt) && candidate.ID < oldest.ID {
			oldest = candidate
		}
	}
	return oldest, legacy.Err()
}
