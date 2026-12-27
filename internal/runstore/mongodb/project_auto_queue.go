// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const projectAutoQueuePrefix = "project-auto:"

var _ runstore.ProjectAutoAdmission = (*FixedTargetLifecycle)(nil)

func validAutoQueueBucket(bucket string) bool {
	project, ok := strings.CutPrefix(bucket, projectAutoQueuePrefix)
	return ok && project != "" && strings.TrimSpace(project) == project
}

func autoQueueFilter(projectIDs []string) bson.D {
	buckets := make([]string, 0, len(projectIDs))
	for _, id := range projectIDs {
		if id != "" {
			buckets = append(buckets, projectAutoQueuePrefix+id)
		}
	}
	return bson.D{{Key: "queue_kind", Value: domain.ExecutionPoolProjectAuto}, {Key: "admission_state", Value: "queued"},
		{Key: "admission_bucket", Value: bson.D{{Key: "$in", Value: buckets}}}}
}

func validUnboundAutoRun(run domain.Run) bool {
	ec := run.ExecutionContext
	return !run.IsWorkspace() && run.WorkflowID != "" && run.WorkflowID != domain.FreeCollaborationWorkflowID &&
		ec.ProjectID != "" && strings.TrimSpace(ec.ProjectID) == ec.ProjectID && ec.ResponsibleUserID > 0 &&
		ec.ExecutionPool == domain.ExecutionPoolProjectAuto && !ec.ExecutionPinned && ec.ExecutionRunnerID == "" &&
		ec.ExecutionMode == "" && ec.RunnerWorkspaceLayout == "" && ec.ParentRunID == "" && ec.WorkspaceRunID == "" &&
		ec.SharedScheduleID == "" && ec.ScheduleJobID == "" && !ec.IsEvolutionReplay()
}

func (r *RunsRepo) prepareAutoDispatch(ctx context.Context, run domain.Run, dispatch runstore.Dispatch, settings FixedTargetSettings) (createDispatchRun, error) {
	if err := settings.validate(); err != nil {
		return nil, err
	}
	if run.Status != "running" || !validUnboundAutoRun(run) || run.ExecutionContext.ProjectID != dispatch.ProjectID ||
		len(run.Artifacts) != 0 || len(run.Logs) != 0 || len(run.Telemetry) != 0 {
		return nil, runstore.ErrRunDispatchRequired
	}
	queue := projectAutoQueuePrefix + dispatch.ProjectID
	if err := r.lockAdmissionBucket(ctx, queue); err != nil {
		return nil, err
	}
	if _, err := r.lockDispatchProject(ctx, dispatch.ProjectID, run.ExecutionContext.ResponsibleUserID); err != nil {
		return nil, err
	}
	if err := r.fenceNewDispatchWorkflow(ctx, run, nil); err != nil {
		return nil, err
	}
	return func(ctx context.Context) (domain.Run, error) {
		at, err := notificationServerNow(ctx, r.db)
		if err != nil {
			return domain.Run{}, err
		}
		run.UpdatedAt, run.QueueEnteredAt = at, at
		run.Revision++
		run.Status, run.AdmissionState = "queued", "queued"
		run.OwnerInstanceID, run.Generation, run.LeaseUntil = "", 0, time.Time{}
		run.ConcurrencyExempt, run.CancelRequested, run.PauseRequested = false, false, false
		run.Events = slices.Clone(run.Events)
		for i := range run.Events {
			if run.Events[i].Type == "run.started" {
				run.Events[i].Type, run.Events[i].Message = "run.queued", "等待项目共享执行机器可用名额"
			}
		}
		return run, r.insertRun(ctx, run, queue)
	}, nil
}

type autoQueuePlan struct {
	run      domain.Run
	snapshot runSnapshot
	plan     runstore.AutoAssignPlan
}

func (r *FixedTargetLifecycle) PromoteExecutionQueuedRuns(ctx context.Context, planner runstore.ProjectAutoPlanner) (runstore.FixedQueueChanges, error) {
	if planner == nil {
		return r.PromoteFixedQueuedRuns(ctx)
	}
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	var changed runstore.FixedQueueChanges
	filter := bson.D{{Key: "admission_state", Value: "queued"}}
	var buckets []string
	if err := r.db.Collection(runSnapshots).Distinct(ctx, "admission_bucket", filter).Decode(&buckets); err != nil {
		return changed, err
	}
	var problems error
	targets := make(map[string]domain.Runner)
	var projects []string
	for _, bucket := range buckets {
		switch {
		case validFixedBucket(bucket):
			targets[bucket] = domain.Runner{}
		case validAutoQueueBucket(bucket):
			projects = append(projects, strings.TrimPrefix(bucket, projectAutoQueuePrefix))
		default:
			problems = errors.Join(problems, errors.New("invalid persisted MongoDB execution queue bucket"))
		}
	}
	if len(projects) > 0 {
		if err := r.reconcileAutoProjectQueues(ctx, projects, &changed); err != nil {
			problems = errors.Join(problems, err)
		}
		if err := r.readAutoRunnerTargets(ctx, projects, targets); err != nil {
			return changed, errors.Join(problems, err)
		}
	}
	keys, loads, err := r.rankExecutionQueues(ctx, targets)
	if err != nil {
		return changed, errors.Join(problems, err)
	}
	for range maxFixedAdvancesPerBucket {
		slices.SortFunc(keys, func(a, b string) int {
			return cmp.Or(cmp.Compare(loads[a].RunningRuns, loads[b].RunningRuns),
				cmp.Compare(loads[a].OccupiedRuns, loads[b].OccupiedRuns), strings.Compare(a, b))
		})
		next := keys[:0]
		for _, bucket := range keys {
			advance, err := r.promoteMergedQueue(ctx, bucket, targets[bucket], planner)
			if err != nil {
				problems = errors.Join(problems, fmt.Errorf("promote MongoDB execution queue %q: %w", bucket, err))
			} else if advance.settledID != "" {
				changed.Settled = append(changed.Settled, advance.settledID)
				next = append(next, bucket)
			} else if advance.claimedID != "" {
				changed.Promoted = append(changed.Promoted, advance.claimedID)
				load := loads[bucket]
				load.RunningRuns++
				load.OccupiedRuns++
				loads[bucket] = load
				next = append(next, bucket)
			}
		}
		if len(next) == 0 {
			break
		}
		keys = next
	}
	return changed, problems
}

func (r *FixedTargetLifecycle) rankExecutionQueues(ctx context.Context, targets map[string]domain.Runner) ([]string, map[string]domain.RunnerLoad, error) {
	buckets := make([]string, 0, len(targets))
	candidates := make([]string, 0, len(targets))
	for bucket, runner := range targets {
		buckets = append(buckets, bucket)
		if runner.ID != "" {
			candidates = append(candidates, bucket)
		}
	}
	loads := make(map[string]domain.RunnerLoad, len(candidates))
	if len(candidates) == 0 {
		return buckets, loads, nil
	}
	filter := bson.D{{Key: "admission_state", Value: "held"}, {Key: "admission_bucket", Value: bson.D{{Key: "$in", Value: candidates}}}}
	rows, err := r.db.Collection(runSnapshots).Find(ctx, filter, options.Find().SetProjection(bson.D{
		{Key: "admission_bucket", Value: 1}, {Key: "status", Value: 1}, {Key: "_id", Value: 0},
	}))
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close(ctx)
	for rows.Next(ctx) {
		var snapshot struct {
			Bucket string `bson:"admission_bucket"`
			Status string `bson:"status"`
		}
		if err := rows.Decode(&snapshot); err != nil {
			return nil, nil, err
		}
		load := loads[snapshot.Bucket]
		load.OccupiedRuns++
		if snapshot.Status == "running" {
			load.RunningRuns++
		}
		loads[snapshot.Bucket] = load
	}
	return buckets, loads, rows.Err()
}

func (r *FixedTargetLifecycle) readAutoRunnerTargets(ctx context.Context, projects []string, targets map[string]domain.Runner) error {
	filter := bson.D{{Key: "shared_project_ids", Value: bson.D{{Key: "$in", Value: projects}}}, activeRunnerRegistryEntries(),
		{Key: "owner_user_id", Value: bson.D{{Key: "$gt", Value: int64(0)}}}, {Key: "status", Value: domain.RunnerStatusOnline}}
	rows, err := r.db.Collection(runnerRegistryEntries).Find(ctx, filter)
	if err != nil {
		return err
	}
	defer rows.Close(ctx)
	for rows.Next(ctx) {
		var doc runnerRegistryDoc
		if err := rows.Decode(&doc); err != nil {
			return err
		}
		runner := doc.runner()
		bucket := r.settings.bucket(runner.ID)
		if bucket != runstore.PlatformAdmissionBucketKey && runner.SessionTokenHash != "" && runner.DefaultSelectionBlocker() == "" {
			targets[bucket] = runner
		}
	}
	return rows.Err()
}

func olderQueueHead(a, b runSnapshot) bool {
	return b.ID == "" || a.QueueEnteredAt.Before(b.QueueEnteredAt) || a.QueueEnteredAt.Equal(b.QueueEnteredAt) && a.ID < b.ID
}

func (r *FixedTargetLifecycle) promoteMergedQueue(ctx context.Context, bucket string, runner domain.Runner,
	planner runstore.ProjectAutoPlanner,
) (queueAdvance, error) {
	if runner.ID == "" {
		return r.advanceFixedQueuedHead(ctx, bucket, r.settings)
	}
	fixed, err := r.oldestQueuedRun(ctx, bucket)
	if err != nil {
		return queueAdvance{}, err
	}
	automatic, err := r.firstCompatibleAutoQueue(ctx, runner, fixed, planner)
	if err != nil {
		return queueAdvance{}, err
	}
	if automatic.snapshot.ID != "" {
		return r.advanceAutoQueuedRun(ctx, bucket, runner, automatic)
	}
	if fixed.ID != "" {
		return r.advanceFixedQueuedHead(ctx, bucket, r.settings)
	}
	return queueAdvance{}, nil
}

func (r *FixedTargetLifecycle) firstCompatibleAutoQueue(ctx context.Context, runner domain.Runner, fixed runSnapshot,
	planner runstore.ProjectAutoPlanner,
) (autoQueuePlan, error) {
	var zero autoQueuePlan
	filter := autoQueueFilter(runner.SharedProjectIDs)
	if fixed.ID != "" {
		filter = append(filter, bson.E{Key: "queue_entered_at", Value: bson.D{{Key: "$lte", Value: fixed.QueueEnteredAt}}})
	}
	order := options.Find().SetSort(bson.D{{Key: "queue_entered_at", Value: 1}, {Key: "_id", Value: 1}}).SetBatchSize(32)
	rows, err := r.db.Collection(runSnapshots).Find(ctx, filter, order)
	if err != nil {
		return zero, err
	}
	defer rows.Close(ctx)
	for rows.Next(ctx) {
		var snapshot runSnapshot
		if err := rows.Decode(&snapshot); err != nil {
			return zero, err
		}
		if !olderQueueHead(snapshot, fixed) {
			break
		}
		run, err := snapshot.decodeHeader()
		if err != nil {
			return zero, err
		}
		if !queuedAutoSnapshot(snapshot, run) {
			return zero, errors.New("invalid persisted project-auto queue head")
		}
		candidate := runner
		candidate.SessionTokenHash, candidate.SessionExpiresAt = "", nil
		if plan, found := planner(run, candidate); found {
			return autoQueuePlan{run, snapshot, plan}, nil
		}
	}
	return zero, rows.Err()
}

func queuedAutoSnapshot(snapshot runSnapshot, run domain.Run) bool {
	return snapshot.QueueKind == domain.ExecutionPoolProjectAuto && snapshot.AdmissionBucket == projectAutoQueuePrefix+run.ExecutionContext.ProjectID &&
		snapshot.AdmissionState == "queued" && run.Status == "queued" && validUnboundAutoRun(run) &&
		snapshot.LeaseState.Lease.Owner == "" && snapshot.LeaseState.Lease.Until.IsZero()
}

func (r *FixedTargetLifecycle) advanceAutoQueuedRun(ctx context.Context, bucket string, runner domain.Runner, choice autoQueuePlan) (queueAdvance, error) {
	return transaction(ctx, r.db.Client(), func(ctx context.Context) (queueAdvance, error) {
		var zero queueAdvance
		if err := r.lockAdmissionBucket(ctx, bucket); err != nil {
			return zero, err
		}
		fixed, err := r.oldestQueuedRun(ctx, bucket)
		if err != nil || !olderQueueHead(choice.snapshot, fixed) {
			return zero, err
		}
		run := choice.run
		run.ExecutionContext.ExecutionPinned = true
		run.ExecutionContext.ExecutionRunnerID = runner.ID
		run.ExecutionContext.ExecutionMode = domain.ExecutionModeRunner
		run.ExecutionContext.RunnerWorkspaceLayout = domain.RunnerWorkspaceLayoutShared
		proposed := choice.plan.ExecutionContext
		if proposed.ExecutionRunnerID != "" && proposed.ExecutionRunnerID != runner.ID ||
			proposed.ProjectID != "" && proposed.ProjectID != run.ExecutionContext.ProjectID ||
			proposed.ResponsibleUserID != 0 && proposed.ResponsibleUserID != run.ExecutionContext.ResponsibleUserID {
			return zero, errors.New("invalid project-auto eligibility plan")
		}
		policy, err := r.fixedTargetAdmission(ctx, run, r.settings, nil)
		if errors.Is(err, runstore.ErrRunDispatchForbidden) {
			return r.rejectAutoQueuedRun(ctx, choice.snapshot, "项目执行权限已失效，运行未启动")
		}
		if errors.Is(err, runstore.ErrRunTargetDenied) || errors.Is(err, runstore.ErrRunTargetUnavailable) {
			return zero, nil
		}
		if err != nil {
			return zero, err
		}
		if policy.Bucket != bucket || !policy.ConcurrencyExempt || !sameAutoRunnerCapabilities(policy.Runner, runner) {
			return zero, nil
		}
		if policy.Limit > 0 {
			used, err := r.db.Collection(runSnapshots).CountDocuments(ctx, admissionFilter(bucket, "held"), options.Count().SetLimit(int64(policy.Limit)))
			if err != nil || used >= int64(policy.Limit) {
				return zero, err
			}
		}
		var locked runSnapshot
		if err := r.lockRun(ctx, run.ID, nil, &locked); err != nil {
			if errors.Is(err, mongo.ErrNoDocuments) {
				return zero, nil
			}
			return zero, err
		}
		current, err := locked.decodeHeader()
		if err != nil || !queuedAutoSnapshot(locked, current) || current.Revision != run.Revision || !policy.runnerSessionLiveAt(locked.LeaseState.LeaseReadAt) {
			return zero, err
		}
		current.ExecutionContext.ExecutionPinned = true
		current.ExecutionContext.ExecutionRunnerID = runner.ID
		current.ExecutionContext.ExecutionMode = domain.ExecutionModeRunner
		current.ExecutionContext.RunnerWorkspaceLayout = domain.RunnerWorkspaceLayoutShared
		current.ConcurrencyExempt, current.Status, current.AdmissionState = true, "running", "held"
		current.WorkflowSnapshot.ExecutorDefaults = choice.plan.ExecutorDefaults
		message := strings.TrimSpace(choice.plan.EventMessage)
		if message == "" {
			message = "项目自动分配执行机器 " + runner.Name
		}
		fields := bson.D{{Key: "admission_bucket", Value: bucket}, {Key: "queue_kind", Value: ""}}
		return queueAdvance{claimedID: current.ID}, r.commitQueueTransition(ctx, current, locked, fields,
			queueTransitionEvent{"execution.bound", message}, queueTransitionEvent{"run.started", "获得运行名额，开始执行"})
	})
}

func sameAutoRunnerCapabilities(a, b domain.Runner) bool {
	// Last seen, registration time and rotating session data are not model,
	// sandbox or runtime capabilities. The transaction separately checks the
	// identity and validity of the current authenticated session.
	for _, runner := range []*domain.Runner{&a, &b} {
		runner.LastSeenAt = nil
		runner.CreatedAt, runner.UpdatedAt = time.Time{}, time.Time{}
		runner.SessionTokenHash, runner.SessionExpiresAt = "", nil
	}
	return reflect.DeepEqual(a, b)
}

func (r *FixedTargetLifecycle) reconcileAutoProjectQueues(ctx context.Context, projects []string, changed *runstore.FixedQueueChanges) error {
	var problems error
	for _, project := range projects {
		for range maxRejectedQueueHeads {
			bucket := projectAutoQueuePrefix + project
			head, err := r.oldestQueuedRun(ctx, bucket)
			if err != nil || head.ID == "" {
				problems = errors.Join(problems, err)
				break
			}
			result, err := transaction(ctx, r.db.Client(), func(ctx context.Context) (queueAdvance, error) {
				candidate, err := head.decodeHeader()
				if err != nil || !queuedAutoSnapshot(head, candidate) {
					return queueAdvance{}, err
				}
				_, err = r.lockDispatchProject(ctx, project, candidate.ExecutionContext.ResponsibleUserID)
				if !errors.Is(err, runstore.ErrRunDispatchForbidden) {
					return queueAdvance{}, err
				}
				return r.rejectAutoQueuedRun(ctx, head, "项目执行权限已失效，运行未启动")
			})
			if err != nil || result.settledID == "" {
				problems = errors.Join(problems, err)
				break
			}
			changed.Settled = append(changed.Settled, result.settledID)
		}
	}
	return problems
}

func (r *FixedTargetLifecycle) rejectAutoQueuedRun(ctx context.Context, observed runSnapshot, message string) (queueAdvance, error) {
	var locked runSnapshot
	if err := r.lockRun(ctx, observed.ID, nil, &locked); err != nil {
		if errors.Is(err, mongo.ErrNoDocuments) {
			return queueAdvance{}, nil
		}
		return queueAdvance{}, err
	}
	run, err := locked.decodeHeader()
	if err != nil || !queuedAutoSnapshot(locked, run) {
		return queueAdvance{}, err
	}
	run.Status, run.AdmissionState = "failed", "unstarted"
	return queueAdvance{settledID: run.ID}, r.commitQueueTransition(ctx, run, locked, bson.D{{Key: "queue_kind", Value: ""}},
		queueTransitionEvent{domain.RunEventFailed, message})
}
