// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func (outcome *fixedDispatchOutcome) record(stage string, elapsed time.Duration) {
	switch stage {
	case "mongo_transaction":
		outcome.txn += elapsed
	case "mongo_retry":
		outcome.retry += elapsed
	default:
		if outcome.details == nil {
			outcome.details = make(map[string]time.Duration)
		}
		outcome.details[stage] += elapsed
	}
}

func (outcome fixedDispatchOutcome) publishTimings(observe func(string, time.Duration), detailed bool) {
	observe("mongo_admission_wait", outcome.wait)
	if outcome.batch > 0 {
		observe("mongo_admission_batch", outcome.batch)
	}
	if outcome.txn > 0 {
		observe("mongo_transaction", outcome.txn)
	}
	if outcome.retry > 0 {
		observe("mongo_retry", outcome.retry)
	}
	if detailed {
		for _, stage := range slices.Sorted(maps.Keys(outcome.details)) {
			observe(stage, outcome.details[stage])
		}
	}
}

// A typed domain rejection can only be produced inside the transaction body,
// before any commit is attempted. Commit and transport errors have no such
// marker, so an uncertain group is never restarted as individual writes.
type fixedDispatchGroupRejection struct{ error }

// The callback returns this before any commit when an already dequeued
// group cannot use the wide bulk path.
var errFixedDispatchNeedsNarrowBatch = errors.New("MongoDB fixed dispatch needs a narrower batch")

func rejectedFixedDispatch(err error) bool {
	return errors.Is(err, runstore.ErrRunDispatchForbidden) || errors.Is(err, runstore.ErrRunTargetDenied) ||
		errors.Is(err, runstore.ErrRunTargetUnavailable) || errors.Is(err, runstore.ErrRunDispatchConflict) ||
		errors.Is(err, runstore.ErrRunDispatchDeleted) || errors.Is(err, runstore.ErrRunDispatchSealed) ||
		errors.Is(err, runstore.ErrRunIDAlreadyDispatched)
}

func (r *RunsRepo) executeFixedDispatchGroup(_ string, group []*fixedDispatchRequest) {
	started := time.Now()
	if len(group) == 1 {
		request := group[0]
		outcome := fixedDispatchOutcome{wait: started.Sub(request.queuedAt)}
		outcome.result, outcome.err = r.applyDispatchRequest(runstore.WithDispatchTiming(request.ctx, outcome.record), request)
		request.done <- outcome
		return
	}

	// Admission has closed. Cancellation of a single observer cannot cancel
	// adjacent accepted commands. Keep even a disconnected group bounded by
	// the earliest original deadline, and report only its committed results.
	deadline := started.Add(operationTimeout)
	var detailed bool
	for _, request := range group {
		if at, ok := request.ctx.Deadline(); ok && at.Before(deadline) {
			deadline = at
		}
		detailed = detailed || runstore.DispatchTimingDetails(request.ctx)
	}
	ctx, cancel := context.WithDeadline(context.Background(), deadline)
	defer cancel()
	if detailed {
		ctx = runstore.WithDispatchTimingDetails(ctx)
	}
	r.executeFixedDispatchBatch(ctx, started, group)
}

func (r *RunsRepo) executeFixedDispatchBatch(ctx context.Context, started time.Time, group []*fixedDispatchRequest) {
	var shared fixedDispatchOutcome
	results, err := dispatchTransaction(runstore.WithDispatchTiming(ctx, shared.record), r.db.Client(), func(tx context.Context) ([]dispatchResult, error) {
		return r.applyFixedDispatchGroup(tx, group)
	})
	if errors.Is(err, errFixedDispatchNeedsNarrowBatch) {
		// The wide attempt has been aborted. Drain the accepted FIFO prefix
		// before the lane can take more waiters, under its original deadline.
		for offset := 0; offset < len(group); offset += fixedDispatchBatchLimit {
			end := min(offset+fixedDispatchBatchLimit, len(group))
			r.executeFixedDispatchBatch(ctx, time.Now(), group[offset:end])
		}
		return
	}
	var rejected fixedDispatchGroupRejection
	canRetryIndividually := errors.As(err, &rejected)
	for i, request := range group {
		outcome := fixedDispatchOutcome{err: err, wait: started.Sub(request.queuedAt), batch: shared.txn, txn: shared.txn, retry: shared.retry, details: shared.details}
		switch {
		case err == nil:
			outcome.result = results[i]
		case canRetryIndividually:
			if cancelErr := request.ctx.Err(); cancelErr != nil {
				outcome.err = cancelErr
			} else {
				outcome.details = maps.Clone(shared.details)
				outcome.result, outcome.err = r.applyDispatchRequest(runstore.WithDispatchTiming(request.ctx, outcome.record), request)
			}
		}
		request.done <- outcome
	}
}

type fixedDispatchReservations struct {
	byKey   map[dispatchID]bson.Raw
	byRunID map[string]dispatchID
}

func readFixedDispatchReservations(ctx context.Context, commands *mongo.Collection, group []*fixedDispatchRequest) (fixedDispatchReservations, error) {
	keys := make([]dispatchID, 0, len(group))
	runIDs := make([]string, 0, len(group))
	for _, request := range group {
		keys = append(keys, request.entry.ID)
		runIDs = append(runIDs, request.entry.RunID)
	}
	// The audited unique indexes bound each branch. Keep the non-empty
	// predicate from the partial run-ID index. A positive limit keeps large
	// historical records readable if they spill into a second batch.
	filter := bson.D{{Key: "$or", Value: bson.A{
		idFilter(bson.D{{Key: "$in", Value: keys}}),
		dispatchRunIDFilter("$in", runIDs),
	}}}
	rows, err := commands.Find(ctx, filter, options.Find().SetLimit(int64(2*len(group))))
	if err != nil {
		return fixedDispatchReservations{}, err
	}
	var matches []bson.Raw
	if err := rows.All(ctx, &matches); err != nil {
		return fixedDispatchReservations{}, err
	}
	if len(matches) == 0 {
		return fixedDispatchReservations{}, nil
	}
	reservations := fixedDispatchReservations{
		byKey:   make(map[dispatchID]bson.Raw, len(matches)),
		byRunID: make(map[string]dispatchID, len(matches)),
	}
	for _, match := range matches {
		var id dispatchID
		if err := match.Lookup("_id").Unmarshal(&id); err != nil {
			return fixedDispatchReservations{}, err
		}
		reservations.byKey[id] = match
		if runID, ok := match.Lookup("run_id").StringValueOK(); ok && runID != "" {
			reservations.byRunID[runID] = id
		}
	}
	return reservations, nil
}

func (s fixedDispatchReservations) forEntry(entry dispatchCommand) (dispatchReservations, error) {
	match, found := s.byKey[entry.ID]
	id, reserved := s.byRunID[entry.RunID]
	result := dispatchReservations{found: found, runIDReserved: reserved && id != entry.ID}
	if found {
		err := bson.Unmarshal(match, &result.existing)
		return result, err
	}
	return result, nil
}

// The lane groups distinct command keys and proposed run IDs. No group
// insert can satisfy a later member's reservation predicates. Known races
// still retry the whole callback with a fresh reservation and admission view.
func (r *RunsRepo) applyFixedDispatchGroup(tx context.Context, group []*fixedDispatchRequest) ([]dispatchResult, error) {
	wide := len(group) > fixedDispatchBatchLimit
	if wide && (r.fixedDispatchBulk == nil || !r.fixedDispatchBulk.enabled.Load()) {
		return nil, errFixedDispatchNeedsNarrowBatch
	}
	commands := r.db.Collection(dispatchCommands)
	timing := dispatchRetryTiming(tx)
	var reserveStarted time.Time
	if timing != nil {
		reserveStarted = time.Now()
	}
	reservations, err := readFixedDispatchReservations(tx, commands, group)
	if timing != nil {
		timing.groupReserve += time.Since(reserveStarted)
	}
	if err != nil {
		return nil, dispatchOperationError(tx, dispatchRetryReservation, err)
	}
	var results []dispatchResult
	if len(reservations.byKey) == 0 {
		results, err = r.applyNewFixedDispatchGroup(tx, commands, group)
	} else if wide {
		return nil, errFixedDispatchNeedsNarrowBatch
	} else {
		results, err = r.applyFixedDispatchGroupWithReservations(tx, commands, group, reservations)
	}
	if rejectedFixedDispatch(err) {
		return nil, fixedDispatchGroupRejection{err}
	}
	return results, err
}

func (r *RunsRepo) applyFixedDispatchGroupWithReservations(tx context.Context, commands *mongo.Collection,
	group []*fixedDispatchRequest, reservations fixedDispatchReservations,
) ([]dispatchResult, error) {
	results := make([]dispatchResult, len(group))
	bucketLocked := false
	var admission dispatchAdmissionSnapshot
	var lockedProject domain.Project
	workflowFences := make(map[dispatchWorkflowFenceKey]bool)
	for i, request := range group {
		reservation, err := reservations.forEntry(request.entry)
		if err != nil {
			return nil, err
		}
		authorize, prepare := r.dispatchActions(request, &bucketLocked, &admission, &lockedProject, workflowFences)
		result, err := r.applyDispatchWithReservations(tx, commands, request.entry, reservation, authorize, prepare)
		if err != nil {
			return nil, err
		}
		results[i] = result
	}
	return results, nil
}

// All members have distinct keys and run IDs, with the same locked bucket,
// project, Runner and settings. Stage quota decisions in lane order so each
// member observes the preceding members' admissions. Holding a slot does
// not enter the FIFO: those members may share a clock sample while the
// Runner is fenced, with expiry checked again before insertion. A queued
// member still samples the primary clock in lane order.
func (r *RunsRepo) applyNewFixedDispatchGroup(tx context.Context, commands *mongo.Collection, group []*fixedDispatchRequest) ([]dispatchResult, error) {
	timing := dispatchRetryTiming(tx)
	var prepareStarted time.Time
	if timing != nil {
		prepareStarted = time.Now()
		defer func() {
			if !prepareStarted.IsZero() {
				timing.groupPrepare += time.Since(prepareStarted)
			}
		}()
	}
	results := make([]dispatchResult, len(group))
	entries := make([]dispatchCommand, 0, len(group))
	snapshots := make([]runSnapshot, 0, len(group))
	var history []runEntry
	bucketLocked := false
	var admission dispatchAdmissionSnapshot
	var lockedProject domain.Project
	var lockedRunner fixedDispatchRunnerFence
	workflowFences := make(map[dispatchWorkflowFenceKey]bool)
	for i, request := range group {
		lockedRunner.reuseClock = i > 0 && admission.canHold()
		policy, err := r.prepareFixedDispatch(tx, request, &bucketLocked, &lockedProject, &lockedRunner, workflowFences)
		if err != nil {
			return nil, err
		}
		if i == 0 && policy.Limit > 0 && r.fixedDispatchBulk != nil && r.fixedDispatchBulk.enabled.Load() {
			var admissionReadStarted time.Time
			if timing != nil {
				admissionReadStarted = time.Now()
			}
			admission, err = r.readFixedBatchAdmission(tx, policy.Bucket, policy.Limit, dispatchAutoProjects(policy.Runner))
			if timing != nil {
				timing.admissionRead += time.Since(admissionReadStarted)
			}
			if err != nil {
				return nil, dispatchOperationError(tx, dispatchRetryAdmission, err)
			}
		}
		run, err := r.stageAdmittedRun(tx, request.run, policy.CheckedAt, policy, &admission)
		if err != nil {
			return nil, err
		}
		snapshot, err := encodeRunSnapshot(run, policy.Bucket)
		if err != nil {
			return nil, err
		}
		runHistory, err := encodeInitialRunEntries(run)
		if err != nil {
			return nil, err
		}
		entries = append(entries, request.entry)
		snapshots = append(snapshots, snapshot)
		history = append(history, runHistory...)
		admission.recordInsert(run.AdmissionState)
		results[i] = dispatchResult{command: request.entry, run: run, created: true}
	}
	if timing != nil {
		persistStarted := time.Now()
		timing.groupPrepare += persistStarted.Sub(prepareStarted)
		prepareStarted = time.Time{}
		defer func() { timing.groupPersist += time.Since(persistStarted) }()
	}
	if bulk := r.fixedDispatchBulk; bulk != nil && bulk.enabled.Load() {
		var runnerCheck *fixedDispatchRunnerFence
		if lockedRunner.reuseClock {
			runnerCheck = &lockedRunner
		}
		if command := bulk.command(r.db.Name(), entries, snapshots, history, runnerCheck); command != nil {
			if err := r.insertFixedDispatchBulk(tx, command, len(entries), len(history), runnerCheck != nil); err != nil {
				return nil, dispatchOperationError(tx, dispatchRetryInsert, err)
			}
			return results, nil
		}
	}
	if lockedRunner.reuseClock {
		lockedRunner.reuseClock = false
		runner, now, err := r.readFixedDispatchRunner(tx, lockedRunner.runner.ID, &lockedRunner)
		if err != nil {
			return nil, dispatchOperationError(tx, dispatchRetryRunner, err)
		}
		if runner.SessionExpiresAt != nil && !runner.SessionExpiresAt.After(now) {
			return nil, runstore.ErrRunTargetUnavailable
		}
	}
	if len(group) > fixedDispatchBatchLimit {
		return nil, errFixedDispatchNeedsNarrowBatch
	}
	if _, err := commands.InsertMany(tx, entries); err != nil {
		if mongo.IsDuplicateKeyError(err) {
			err = errWriteRace
		}
		return nil, dispatchOperationError(tx, dispatchRetryInsert, err)
	}
	if _, err := r.db.Collection(runSnapshots).InsertMany(tx, snapshots); err != nil {
		return nil, dispatchOperationError(tx, dispatchRetryInsert, fmt.Errorf("insert initial MongoDB runs: %w", err))
	}
	if err := insertEntries(tx, r.db.Collection(runEntries), history); err != nil {
		return nil, dispatchOperationError(tx, dispatchRetryInsert, err)
	}
	if _, err := r.db.Collection(dispatchKeys).InsertMany(tx, entries); err != nil {
		return nil, dispatchOperationError(tx, dispatchRetryInsert, err)
	}
	return results, nil
}
