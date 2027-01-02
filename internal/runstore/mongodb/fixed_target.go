// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
	"slices"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runnerstore"
	"agentflow/internal/runstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// FixedTargetSettings describes the platform pool from trusted server
// configuration. API clients never supply these settings. Private Run limits
// and all project grants are read from their MongoDB records.
type FixedTargetSettings struct {
	PlatformRunnerIDs []string
	PlatformRunLimit  int
}

func (settings FixedTargetSettings) validate() error {
	if settings.PlatformRunLimit < 0 {
		return errors.New("invalid MongoDB platform Runner admission limit")
	}
	return nil
}

func (settings FixedTargetSettings) bucket(runnerID string) string {
	if slices.Contains(settings.PlatformRunnerIDs, runnerID) {
		return runstore.PlatformAdmissionBucketKey
	}
	return runstore.RunnerAdmissionBucketKey(runnerID)
}

func (r *RunsRepo) lockDispatchProject(ctx context.Context, projectID string, userID int64) (domain.Project, error) {
	runners := RunnersRepo{db: r.db}
	project, err := runners.lockWritableRunnerProject(ctx, projectID, userID)
	if errors.Is(err, runnerstore.ErrProjectDenied) {
		return domain.Project{}, runstore.ErrRunDispatchForbidden
	}
	return project, dispatchOperationError(ctx, dispatchRetryProject, err)
}

// A grouped dispatch can reuse the project projection only after writing the
// same authority document in this transaction. Project membership and archive
// changes contend on that document. A retried transaction starts without it.
func (r *RunsRepo) lockFixedDispatchProject(ctx context.Context, projectID string, actor int64, locked *domain.Project) (domain.Project, error) {
	if locked != nil && locked.ID == projectID && projectID != "" {
		if actor <= 0 || !runnerstore.WritableProject(*locked, projectID, actor) {
			return domain.Project{}, runstore.ErrRunDispatchForbidden
		}
		return *locked, nil
	}
	project, err := r.lockDispatchProject(ctx, projectID, actor)
	if err == nil && locked != nil {
		*locked = project
	}
	return project, err
}

// fixedTargetAdmission runs under the bucket lock. Project and Runner write
// fences prevent a committed membership or grant change from being missed by
// a dispatch or promotion using an earlier snapshot.
func (r *RunsRepo) fixedTargetAdmission(ctx context.Context, run domain.Run, settings FixedTargetSettings, lockedProject *domain.Project) (dispatchAdmission, error) {
	return r.fixedTargetAdmissionWithRunnerFence(ctx, run, settings, lockedProject, nil)
}

type fixedDispatchRunnerFence struct {
	runner         domain.Runner
	checkedAt      time.Time
	admissionFence bson.ObjectID
	reuseClock     bool
}

func (r *RunsRepo) fixedTargetAdmissionWithRunnerFence(ctx context.Context, run domain.Run, settings FixedTargetSettings,
	lockedProject *domain.Project, lockedRunner *fixedDispatchRunnerFence,
) (dispatchAdmission, error) {
	var zero dispatchAdmission
	target := run.ExecutionContext
	if !target.ExecutionPinned || target.ExecutionMode != domain.ExecutionModeRunner || target.ExecutionRunnerID == "" ||
		target.ExecutionRunnerID != strings.TrimSpace(target.ExecutionRunnerID) {
		return zero, runstore.ErrRunTargetDenied
	}
	project, err := r.lockFixedDispatchProject(ctx, target.ProjectID, target.ResponsibleUserID, lockedProject)
	if err != nil {
		return zero, err
	}
	runner, checkedAt, err := r.readFixedDispatchRunner(ctx, target.ExecutionRunnerID, lockedRunner)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return zero, runstore.ErrRunTargetDenied
	}
	if err != nil {
		return zero, dispatchOperationError(ctx, dispatchRetryRunner, err)
	}
	policy := dispatchAdmission{Bucket: settings.bucket(runner.ID), Limit: settings.PlatformRunLimit,
		RunnerSessionExpiresAt: runner.SessionExpiresAt, Runner: runner, CheckedAt: checkedAt}
	if policy.Bucket == runstore.PlatformAdmissionBucketKey {
		if runner.OwnerUserID != 0 {
			return zero, runstore.ErrRunTargetDenied
		}
	} else {
		if !runnerstore.SharedByWritableOwner(runner, project) {
			return zero, runstore.ErrRunTargetDenied
		}
		policy.Limit, policy.ConcurrencyExempt = runner.RunLimit, true
	}
	if runner.Status != domain.RunnerStatusOnline || runner.SessionTokenHash == "" ||
		!policy.runnerSessionLiveAt(checkedAt) {
		return zero, runstore.ErrRunTargetUnavailable
	}
	if lockedRunner != nil {
		lockedRunner.runner, lockedRunner.checkedAt = runner, checkedAt
	}
	return policy, nil
}

// Only a successful write to this Runner in the current transaction can
// supply lockedRunner. Membership, sharing, lease and availability changes
// contend on the row. A caller reusing a clock sample must recheck the
// Runner's expiry against a fresh primary timestamp before inserting.
func (r *RunsRepo) readFixedDispatchRunner(ctx context.Context, id string, lockedRunner *fixedDispatchRunnerFence) (domain.Runner, time.Time, error) {
	collection := r.db.Collection(runnerRegistryEntries)
	filter := append(idFilter(id), activeRunnerRegistryEntries())
	timing := dispatchRetryTiming(ctx)
	if lockedRunner != nil && lockedRunner.runner.ID == id {
		if lockedRunner.reuseClock {
			return lockedRunner.runner, lockedRunner.checkedAt, nil
		}
		var clock struct {
			CheckedAt time.Time `bson:"clock"`
		}
		if timing != nil {
			started := time.Now()
			defer func() { timing.runnerClock += time.Since(started) }()
		}
		projection := bson.D{{Key: "_id", Value: 0}, {Key: "clock", Value: "$$NOW"}}
		if err := collection.FindOne(ctx, filter, options.FindOne().SetProjection(projection)).Decode(&clock); err != nil {
			return domain.Runner{}, time.Time{}, err
		}
		if clock.CheckedAt.IsZero() {
			return domain.Runner{}, time.Time{}, errors.New("MongoDB fixed Runner admission clock is unavailable")
		}
		return lockedRunner.runner, clock.CheckedAt.UTC(), nil
	}
	var doc struct {
		Runner    runnerRegistryDoc `bson:",inline"`
		CheckedAt time.Time         `bson:"admission_checked_at"`
	}
	if timing != nil {
		started := time.Now()
		defer func() { timing.runnerFence += time.Since(started) }()
	}
	fence := bson.NewObjectID()
	fields := bson.D{{Key: "admission_checked_at", Value: "$$NOW"}, {Key: "admission_fence", Value: fence}}
	opts := options.FindOneAndUpdate().SetReturnDocument(options.After)
	if err := collection.FindOneAndUpdate(ctx, filter, mongo.Pipeline{setFields(fields)}, opts).Decode(&doc); err != nil {
		return domain.Runner{}, time.Time{}, err
	}
	if lockedRunner != nil {
		lockedRunner.admissionFence = fence
	}
	return doc.Runner.runner(), doc.CheckedAt.UTC(), nil
}

func (policy dispatchAdmission) runnerSessionLiveAt(now time.Time) bool {
	return policy.RunnerSessionExpiresAt == nil || policy.RunnerSessionExpiresAt.After(now)
}

func runnerSessionLiveFilter(expiresAt time.Time) bson.E {
	// The Runner registry stores nanoseconds and MongoDB samples the clock
	// in milliseconds. Round up so a strict BSON date comparison still
	// includes the last clock sample when expiry is between milliseconds.
	cutoff := expiresAt.Truncate(time.Millisecond)
	if cutoff.Before(expiresAt) {
		cutoff = cutoff.Add(time.Millisecond)
	}
	return bson.E{Key: "$expr", Value: bson.D{{Key: "$lt", Value: bson.A{"$$NOW", cutoff}}}}
}
