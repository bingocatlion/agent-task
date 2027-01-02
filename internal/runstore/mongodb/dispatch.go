// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

var (
	_ runstore.DispatchRegistry = (*RunsRepo)(nil)
	_ runstore.Leases           = (*RunsRepo)(nil)
	_ runstore.WorkspaceBinding = (*RunsRepo)(nil)
)

// RunsRepo owns the MongoDB execution dispatch command and run projections.
// OpenRunsRepo audits the explicitly installed catalog without changing it.
type RunsRepo struct {
	db                 *mongo.Database
	fixedDispatchLanes fixedDispatchLanes
	fixedDispatchBulk  *fixedDispatchBulkSupport
	indexedReplay      bool
	snapshotRead       bool
}

func OpenRunsRepo(ctx context.Context, db *mongo.Database) (*RunsRepo, error) {
	db = executionDatabase(db)
	primary, err := readReplicaPrimary(ctx, db)
	if err != nil {
		return nil, err
	}
	if _, err := auditDispatchSchema(ctx, db); err != nil {
		return nil, err
	}
	return newRunsRepo(db, primary), nil
}

func newRunsRepo(db *mongo.Database, primary executionReplicaPrimary) *RunsRepo {
	bulk := dispatchBulkSupport(primary)
	return &RunsRepo{db: db, fixedDispatchBulk: bulk, fixedDispatchLanes: fixedDispatchLanes{bulk: bulk},
		indexedReplay: primary.MaxWireVersion == mongoDispatchIndexedReplayWireVersion,
		snapshotRead:  primary.MaxWireVersion == mongoSnapshotReadWireVersion}
}

type dispatchID struct {
	ProjectID string `bson:"project_id"`
	Key       string `bson:"key"`
}

type dispatchCommand struct {
	ID          dispatchID `bson:"_id"`
	Fingerprint string     `bson:"fingerprint"`
	RunID       string     `bson:"run_id"`
	AppliedAt   time.Time  `bson:"applied_at"`
}

type dispatchResult struct {
	command dispatchCommand
	run     domain.Run
	created bool
}

type dispatchReservations struct {
	existing      dispatchCommand
	found         bool
	runIDReserved bool
}

func readDispatchReservations(ctx context.Context, commands *mongo.Collection, entry dispatchCommand) (dispatchReservations, error) {
	var result dispatchReservations
	key := idFilter(entry.ID)
	if entry.RunID == "" {
		err := commands.FindOne(ctx, key).Decode(&result.existing)
		if errors.Is(err, mongo.ErrNoDocuments) {
			return result, nil
		}
		result.found = err == nil
		return result, err
	}
	// The audited partial run-ID index covers non-empty IDs. Both OR
	// branches match at most one row, so all results fit in one batch.
	runID := dispatchRunIDFilter("$eq", entry.RunID)
	filter := bson.D{{Key: "$or", Value: bson.A{key, runID}}}
	rows, err := commands.Find(ctx, filter, options.Find().SetLimit(-2))
	if err != nil {
		return result, err
	}
	var matches []bson.Raw
	if err := rows.All(ctx, &matches); err != nil {
		return result, err
	}
	for _, match := range matches {
		var id dispatchID
		if err := match.Lookup("_id").Unmarshal(&id); err != nil {
			return result, err
		}
		if id == entry.ID {
			if err := bson.Unmarshal(match, &result.existing); err != nil {
				return result, err
			}
			result.found = true
		} else {
			result.runIDReserved = true
		}
	}
	return result, nil
}

func dispatchRunIDFilter(operator string, value any) bson.D {
	return bson.D{{Key: "run_id", Value: bson.D{{Key: operator, Value: value}, {Key: "$gt", Value: ""}}}}
}

func (r *RunsRepo) RunForDispatch(projectID, key, fingerprint string) (domain.Run, error) {
	return r.runForDispatch(context.Background(), dispatchID{ProjectID: projectID, Key: key}, fingerprint)
}

// ReplayBeforeDispatch can skip the read-only transaction on a speculative
// miss. The caller must still create the run through the normal write
// transaction, which rechecks the key before any dispatch can be acknowledged.
func (r *RunsRepo) ReplayBeforeDispatch(ctx context.Context, dispatch runstore.Dispatch) (domain.Run, error) {
	id := dispatchID{ProjectID: dispatch.ProjectID, Key: dispatch.DispatchKey}
	if r.snapshotRead {
		_, err := readExecutionSnapshot(ctx, r.db.Client(), func(ctx context.Context) (dispatchCommand, error) {
			return r.readDispatchReplayEntry(ctx, id)
		})
		if errors.Is(err, mongo.ErrNoDocuments) {
			return domain.Run{}, runstore.ErrRunDispatchNotFound
		}
		if err != nil {
			return domain.Run{}, err
		}
	}
	// A replay hit uses the existing transaction and its majority commit.
	return r.runForDispatch(ctx, id, dispatch.Fingerprint)
}

func (r *RunsRepo) runForDispatch(ctx context.Context, id dispatchID, fingerprint string) (domain.Run, error) {
	return transaction(ctx, r.db.Client(), func(ctx context.Context) (domain.Run, error) {
		entry, err := r.readDispatchReplayEntry(ctx, id)
		if errors.Is(err, mongo.ErrNoDocuments) {
			return domain.Run{}, runstore.ErrRunDispatchNotFound
		}
		if err != nil {
			return domain.Run{}, err
		}
		return r.resolveDispatch(ctx, entry, fingerprint)
	})
}

func (r *RunsRepo) SealRunDispatch(projectID, key string) (domain.Run, error) {
	result, err := r.applyDispatch(context.Background(), dispatchCommand{
		ID: dispatchID{ProjectID: projectID, Key: key}, AppliedAt: time.Now().UTC(),
	}, nil, nil)
	if err != nil {
		return domain.Run{}, err
	}
	if result.command.RunID == "" {
		return domain.Run{}, runstore.ErrRunDispatchSealed
	}
	return result.run, nil
}

type dispatchAdmission struct {
	Bucket                 string
	Limit                  int
	ConcurrencyExempt      bool
	RunnerSessionExpiresAt *time.Time
	Runner                 domain.Runner
	CheckedAt              time.Time
}

type createDispatchRun func(context.Context) (domain.Run, error)

func newDispatchCommand(run domain.Run, dispatch runstore.Dispatch) dispatchCommand {
	return dispatchCommand{
		ID:          dispatchID{ProjectID: dispatch.ProjectID, Key: dispatch.DispatchKey},
		Fingerprint: dispatch.Fingerprint, RunID: run.ID, AppliedAt: time.Now().UTC(),
	}
}

// CreateDispatchedRun authorizes new fixed-target work and reserves its slot
// in the same transaction. The application sets ResponsibleUserID from the
// authenticated actor. A replay only rechecks that actor's project scope.
func (r *RunsRepo) CreateDispatchedRun(ctx context.Context, run domain.Run, dispatch runstore.Dispatch,
	settings FixedTargetSettings,
) (domain.Run, bool, error) {
	if isNestedRunID(run.ID) {
		return domain.Run{}, false, runstore.ErrRunIDAlreadyDispatched
	}
	if run.ID == "" || dispatch.Fingerprint == "" {
		return domain.Run{}, false, errors.New("MongoDB dispatch requires a run ID and fingerprint")
	}
	request := fixedDispatchRequest{run: run, dispatch: dispatch, settings: settings, entry: newDispatchCommand(run, dispatch)}
	target := run.ExecutionContext
	if target.ExecutionPool != domain.ExecutionPoolProjectAuto && target.ExecutionPinned && target.ExecutionMode == domain.ExecutionModeRunner &&
		target.ExecutionRunnerID != "" && strings.TrimSpace(target.ExecutionRunnerID) == target.ExecutionRunnerID {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, operationTimeout)
		defer cancel()
		request.ctx, request.queuedAt = ctx, time.Now()
		request.done = make(chan fixedDispatchOutcome, 1)
		request.batchable = dispatch.ProjectID != "" && dispatch.DispatchKey != "" && settings.validate() == nil && checkInitialRun(run, dispatch) == nil
		observe := runstore.DispatchTimingObserver(ctx)
		var startupWindow time.Duration
		if bulk := r.fixedDispatchBulk; bulk != nil && bulk.enabled.Load() {
			startupWindow = fixedDispatchStartupWindow
		}
		outcome, admitted := r.fixedDispatchLanes.submit(settings.bucket(target.ExecutionRunnerID), &request, startupWindow, r.executeFixedDispatchGroup)
		if admitted {
			if observe != nil {
				outcome.publishTimings(observe, runstore.DispatchTimingDetails(ctx))
			}
			return outcome.result.run, outcome.result.created, outcome.err
		}
		if observe != nil {
			observe("mongo_admission_bypass", time.Since(request.queuedAt))
		}
	}
	result, err := r.applyDispatchRequest(ctx, &request)
	return result.run, result.created, err
}

func (r *RunsRepo) applyDispatchRequest(ctx context.Context, request *fixedDispatchRequest) (dispatchResult, error) {
	authorize, prepare := r.dispatchActions(request, nil, nil, nil, nil)
	return r.applyDispatch(ctx, request.entry, authorize, prepare)
}

func (r *RunsRepo) dispatchActions(request *fixedDispatchRequest, bucketLocked *bool, batch *dispatchAdmissionSnapshot,
	lockedProject *domain.Project, workflowFences map[dispatchWorkflowFenceKey]bool,
) (func(context.Context) error, func(context.Context) (createDispatchRun, error)) {
	run, dispatch, settings := request.run, request.dispatch, request.settings
	recheckProject := func(ctx context.Context) error {
		_, err := r.lockFixedDispatchProject(ctx, dispatch.ProjectID, run.ExecutionContext.ResponsibleUserID, lockedProject)
		return err
	}
	prepare := func(ctx context.Context) (createDispatchRun, error) {
		if run.ExecutionContext.ExecutionPool == domain.ExecutionPoolProjectAuto {
			return r.prepareAutoDispatch(ctx, run, dispatch, settings)
		}
		policy, err := r.prepareFixedDispatch(ctx, request, bucketLocked, lockedProject, nil, workflowFences)
		if err != nil {
			return nil, err
		}
		return func(ctx context.Context) (domain.Run, error) {
			return r.createAdmittedRun(ctx, run, policy.CheckedAt, policy, batch)
		}, nil
	}
	return recheckProject, prepare
}

func (r *RunsRepo) prepareFixedDispatch(ctx context.Context, request *fixedDispatchRequest, bucketLocked *bool,
	lockedProject *domain.Project, lockedRunner *fixedDispatchRunnerFence, workflowFences map[dispatchWorkflowFenceKey]bool,
) (dispatchAdmission, error) {
	run, settings := request.run, request.settings
	if err := checkInitialRun(run, request.dispatch); err != nil {
		return dispatchAdmission{}, err
	}
	if err := settings.validate(); err != nil {
		return dispatchAdmission{}, err
	}
	bucket := settings.bucket(run.ExecutionContext.ExecutionRunnerID)
	if bucketLocked == nil || !*bucketLocked {
		if err := r.lockAdmissionBucket(ctx, bucket); err != nil {
			return dispatchAdmission{}, dispatchOperationError(ctx, dispatchRetryBucket, err)
		}
		if bucketLocked != nil {
			*bucketLocked = true
		}
	}
	policy, err := r.fixedTargetAdmissionWithRunnerFence(ctx, run, settings, lockedProject, lockedRunner)
	if err != nil {
		return dispatchAdmission{}, err
	}
	if err := r.fenceNewDispatchWorkflow(ctx, run, workflowFences); err != nil {
		return dispatchAdmission{}, dispatchOperationError(ctx, dispatchRetryWorkflow, err)
	}
	if policy.Bucket != bucket {
		return dispatchAdmission{}, errors.New("MongoDB dispatch admission bucket changed during creation")
	}
	return policy, nil
}

func (r *RunsRepo) stageAdmittedRun(ctx context.Context, run domain.Run, at time.Time, policy dispatchAdmission, batch *dispatchAdmissionSnapshot) (domain.Run, error) {
	run.UpdatedAt = at
	run.Revision++
	run.LeaseUntil = run.LeaseUntil.Truncate(time.Millisecond)
	run.WorkspaceCleanedAt = run.WorkspaceCleanedAt.Truncate(time.Millisecond)
	if err := r.admitDispatch(ctx, &run, policy, batch); err != nil {
		return domain.Run{}, dispatchOperationError(ctx, dispatchRetryAdmission, err)
	}
	return run, nil
}

func (r *RunsRepo) createAdmittedRun(ctx context.Context, run domain.Run, at time.Time, policy dispatchAdmission, batch *dispatchAdmissionSnapshot) (domain.Run, error) {
	run, err := r.stageAdmittedRun(ctx, run, at, policy, batch)
	if err != nil {
		return domain.Run{}, err
	}
	if err := r.insertRun(ctx, run, policy.Bucket); err != nil {
		return run, dispatchOperationError(ctx, dispatchRetryInsert, err)
	}
	if batch != nil {
		batch.recordInsert(run.AdmissionState)
	}
	return run, nil
}

func (r *RunsRepo) applyDispatch(ctx context.Context, entry dispatchCommand,
	authorizeReplay func(context.Context) error, prepare func(context.Context) (createDispatchRun, error),
) (dispatchResult, error) {
	if entry.ID.ProjectID == "" || entry.ID.Key == "" {
		return dispatchResult{}, errors.New("MongoDB dispatch requires a project and key")
	}
	return dispatchTransaction(ctx, r.db.Client(), func(ctx context.Context) (dispatchResult, error) {
		return r.applyDispatchInTransaction(ctx, entry, authorizeReplay, prepare)
	})
}

func dispatchTransaction[T any](ctx context.Context, client *mongo.Client, apply func(context.Context) (T, error)) (T, error) {
	observe := runstore.DispatchTimingObserver(ctx)
	var attemptStarted time.Time
	var retry time.Duration
	var details *dispatchRetryTimings
	if observe != nil {
		if runstore.DispatchTimingDetails(ctx) {
			details = &dispatchRetryTimings{}
			ctx = context.WithValue(ctx, dispatchRetryTimingsKey{}, details)
		}
		started := time.Now()
		defer func() {
			observe("mongo_transaction", time.Since(started))
			if retry > 0 {
				observe("mongo_retry", retry)
			}
			if details != nil {
				details.publish(observe)
			}
		}()
	}
	return transaction(ctx, client, func(ctx context.Context) (T, error) {
		if observe != nil {
			started := time.Now()
			if !attemptStarted.IsZero() {
				// A new callback means the preceding attempt was abandoned.
				// Include its work, abort or failed commit, and the retry wait.
				elapsed := started.Sub(attemptStarted)
				retry += elapsed
				if details != nil {
					details.recordAbandonedAttempt(elapsed)
				}
			}
			attemptStarted = started
		}
		return apply(ctx)
	})
}

func (r *RunsRepo) applyDispatchInTransaction(ctx context.Context, entry dispatchCommand,
	authorizeReplay func(context.Context) error, prepare func(context.Context) (createDispatchRun, error),
) (dispatchResult, error) {
	commands := r.db.Collection(dispatchCommands)
	reservations, err := readDispatchReservations(ctx, commands, entry)
	if err != nil {
		return dispatchResult{}, dispatchOperationError(ctx, dispatchRetryReservation, err)
	}
	return r.applyDispatchWithReservations(ctx, commands, entry, reservations, authorizeReplay, prepare)
}

func (r *RunsRepo) applyDispatchWithReservations(ctx context.Context, commands *mongo.Collection, entry dispatchCommand,
	reservations dispatchReservations, authorizeReplay func(context.Context) error, prepare func(context.Context) (createDispatchRun, error),
) (dispatchResult, error) {
	if reservations.found {
		existing := reservations.existing
		if authorizeReplay != nil {
			if err := authorizeReplay(ctx); err != nil {
				return dispatchResult{}, err
			}
		}
		if prepare == nil && existing.RunID == "" {
			return dispatchResult{command: existing}, nil
		}
		run, err := r.resolveDispatch(ctx, existing, entry.Fingerprint)
		return dispatchResult{command: existing, run: run}, err
	}
	var create createDispatchRun
	var err error
	if prepare != nil {
		create, err = prepare(ctx)
		if err != nil {
			return dispatchResult{}, err
		}
	}
	// Check the reservation only after authorization. An immutable
	// command still reserves its run ID after the run is deleted.
	if reservations.runIDReserved {
		return dispatchResult{}, runstore.ErrRunIDAlreadyDispatched
	}
	if _, err := commands.InsertOne(ctx, entry); err != nil {
		if mongo.IsDuplicateKeyError(err) {
			err = errWriteRace
		}
		return dispatchResult{}, dispatchOperationError(ctx, dispatchRetryInsert, err)
	}
	var run domain.Run
	if create != nil {
		run, err = create(ctx)
		if err != nil {
			return dispatchResult{}, err
		}
	}
	if _, err := r.db.Collection(dispatchKeys).InsertOne(ctx, entry); err != nil {
		return dispatchResult{}, dispatchOperationError(ctx, dispatchRetryInsert, err)
	}
	return dispatchResult{command: entry, run: run, created: create != nil}, nil
}

func (r *RunsRepo) resolveDispatch(ctx context.Context, entry dispatchCommand, fingerprint string) (domain.Run, error) {
	if entry.RunID == "" {
		return domain.Run{}, runstore.ErrRunDispatchSealed
	}
	if fingerprint != "" && fingerprint != entry.Fingerprint {
		return domain.Run{}, runstore.ErrRunDispatchConflict
	}
	run, err := r.readRun(ctx, entry.RunID, runProgress)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return domain.Run{}, runstore.ErrRunDispatchDeleted
	}
	if err == nil && run.ExecutionContext.ProjectID != entry.ID.ProjectID {
		return domain.Run{}, fmt.Errorf("MongoDB dispatch %q points to a run outside its project", entry.ID.Key)
	}
	return run, err
}

// RebuildDispatchIndex restores derived lookups from committed commands. Both
// a dispatch and its index row are committed together, so live writes during
// rebuild can be skipped by the scan without leaving a gap.
func (r *RunsRepo) RebuildDispatchIndex(ctx context.Context) error {
	commands, err := r.db.Collection(dispatchCommands).Find(ctx, bson.D{})
	if err != nil {
		return err
	}
	defer commands.Close(ctx)
	keys := r.db.Collection(dispatchKeys)
	for commands.Next(ctx) {
		var entry dispatchCommand
		if err := commands.Decode(&entry); err != nil {
			return err
		}
		if _, err := keys.ReplaceOne(ctx, idFilter(entry.ID), entry, options.Replace().SetUpsert(true)); err != nil {
			return fmt.Errorf("rebuild MongoDB dispatch index: %w", err)
		}
	}
	return commands.Err()
}

func idFilter(id any) bson.D { return bson.D{{Key: "_id", Value: id}} }
