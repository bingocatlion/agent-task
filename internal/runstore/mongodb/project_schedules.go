// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/cronexpr"
	"agentflow/internal/domain"
	"agentflow/internal/gitcredentialstore"
	"agentflow/internal/issuestore"
	"agentflow/internal/runnerstore"
	"agentflow/internal/runstore"
	"agentflow/internal/schedulestore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const (
	projectSchedules      = "execution_project_schedules"
	projectOccurrences    = "execution_project_schedule_occurrences"
	projectIssueScanLimit = 100
)

type ProjectSchedulesRepo struct {
	db *mongo.Database
}

var _ schedulestore.ProjectSchedules = (*ProjectSchedulesRepo)(nil)

type projectScheduleDoc struct {
	Key                           schedulestore.ProjectScheduleKey `bson:"_id"`
	schedulestore.ProjectSchedule `bson:",inline"`
	Generation                    int64     `bson:"generation"`
	LeaseUntil                    time.Time `bson:"lease_until"`
	LastDueAt                     time.Time `bson:"last_due_at"`
	CheckedAt                     time.Time `bson:"checked_at"`
	ScanAfter                     int       `bson:"scan_after"`
}

func (r *ProjectSchedulesRepo) SaveProjectSchedule(ctx context.Context, request schedulestore.ProjectSchedule) (schedulestore.ProjectSchedule, error) {
	var zero schedulestore.ProjectSchedule
	request.Name, request.Cron = strings.TrimSpace(request.Name), strings.TrimSpace(request.Cron)
	request.NextRunAt = time.Time{}
	if !scheduleIDPattern.MatchString(request.ID) || request.ProjectID == "" || request.ActorID <= 0 ||
		request.Name == "" || len(request.Name) > 255 || request.WorkflowID == "" || request.RunnerID == "" ||
		request.Version < 0 || request.Version == math.MaxInt64 {
		return zero, apperr.New(apperr.Invalid, "invalid project schedule definition")
	}
	authority := RunsRepo{db: r.db}
	now, err := authority.calendarServerTime(ctx)
	if err != nil {
		return zero, err
	}
	if _, err := cronexpr.Next(request.Cron, now); err != nil {
		return zero, apperr.New(apperr.Invalid, err.Error())
	}
	return transaction(ctx, r.db.Client(), func(ctx context.Context) (schedulestore.ProjectSchedule, error) {
		project, err := authority.lockDispatchProject(ctx, request.ProjectID, request.ActorID)
		if err != nil {
			return zero, err
		}
		if err := authority.lockCalendarAccounts(ctx, request.ActorID); err != nil {
			return zero, err
		}
		key := schedulestore.ProjectScheduleKey{ProjectID: request.ProjectID, ScheduleID: request.ID}
		var old projectScheduleDoc
		err = r.db.Collection(projectSchedules).FindOne(ctx, idFilter(key)).Decode(&old)
		exists := err == nil
		if err != nil && !errors.Is(err, mongo.ErrNoDocuments) {
			return zero, err
		}
		if exists && old.Version == request.Version+1 && old.sameDefinition(request) {
			return old.ProjectSchedule, nil
		}
		if old.Version != request.Version {
			return zero, schedulestore.ErrJobChanged
		}

		saved := request
		saved.Version++
		if saved.Enabled {
			if _, err := authority.lockPublishedCalendarWorkflow(ctx, saved.ProjectID, saved.WorkflowID); err != nil {
				return zero, err
			}
			runners := RunnersRepo{db: r.db}
			runner, err := runners.lockActiveRunner(ctx, saved.RunnerID)
			if errors.Is(err, runnerstore.ErrNotFound) || err == nil && !runnerstore.SharedByWritableOwner(runner, project) {
				return zero, runstore.ErrRunTargetDenied
			}
			if err != nil {
				return zero, err
			}
			anchor := now
			if old.LastDueAt.After(anchor) {
				anchor = old.LastDueAt
			}
			saved.NextRunAt, err = cronexpr.Next(saved.Cron, anchor)
			if err != nil {
				return zero, err
			}
		}
		doc := projectScheduleDoc{Key: key, ProjectSchedule: saved, Generation: old.Generation, LastDueAt: old.LastDueAt, ScanAfter: old.ScanAfter}
		if !exists {
			_, err := r.db.Collection(projectSchedules).InsertOne(ctx, doc)
			if mongo.IsDuplicateKeyError(err) {
				return zero, errWriteRace
			}
			return saved, err
		}
		updated, err := r.db.Collection(projectSchedules).ReplaceOne(ctx, idFilter(key), doc)
		if err != nil {
			return zero, err
		}
		if updated.MatchedCount != 1 {
			return zero, errWriteRace
		}
		id := schedulestore.ProjectOccurrenceID{Schedule: key, DueAt: old.NextRunAt}
		filter := append(idFilter(id), bson.E{Key: "status", Value: "claimed"})
		_, err = r.db.Collection(projectOccurrences).UpdateOne(ctx, filter, bson.D{
			{Key: "$set", Value: bson.D{{Key: "status", Value: "canceled"}, {Key: "reason", Value: "schedule_changed"}}},
			{Key: "$currentDate", Value: bson.D{{Key: "finished_at", Value: true}}},
		})
		return saved, err
	})
}

func (s projectScheduleDoc) sameDefinition(request schedulestore.ProjectSchedule) bool {
	return s.ProjectID == request.ProjectID && s.ID == request.ID && s.Name == request.Name && s.ActorID == request.ActorID &&
		s.WorkflowID == request.WorkflowID && s.RunnerID == request.RunnerID && s.Cron == request.Cron && s.Enabled == request.Enabled
}

func (r *ProjectSchedulesRepo) ListProjectSchedules(ctx context.Context, projectID string) ([]schedulestore.ProjectSchedule, error) {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	cursor, err := r.db.Collection(projectSchedules).Find(ctx, bson.D{{Key: "project_id", Value: projectID}},
		options.Find().SetSort(bson.D{{Key: "schedule_id", Value: 1}}).SetLimit(100))
	if err != nil {
		return nil, err
	}
	schedules := make([]schedulestore.ProjectSchedule, 0)
	err = cursor.All(ctx, &schedules)
	return schedules, err
}

func (r *ProjectSchedulesRepo) ListProjectScheduleOccurrences(ctx context.Context, key schedulestore.ProjectScheduleKey) ([]schedulestore.ProjectOccurrence, error) {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	filter := bson.D{{Key: "_id.schedule.project_id", Value: key.ProjectID}, {Key: "_id.schedule.schedule_id", Value: key.ScheduleID}}
	cursor, err := r.db.Collection(projectOccurrences).Find(ctx, filter,
		options.Find().SetSort(bson.D{{Key: "_id.due_at", Value: -1}}).SetLimit(100))
	if err != nil {
		return nil, err
	}
	out := make([]schedulestore.ProjectOccurrence, 0)
	err = cursor.All(ctx, &out)
	return out, err
}

func (r *ProjectSchedulesRepo) ClaimProjectScheduleOccurrence(ctx context.Context) (schedulestore.ProjectOccurrence, bool, error) {
	var zero schedulestore.ProjectOccurrence
	authority := RunsRepo{db: r.db}
	cutoff, err := authority.calendarServerTime(ctx)
	if err != nil {
		return zero, false, err
	}
	result, err := transaction(ctx, r.db.Client(), func(ctx context.Context) (schedulestore.ProjectOccurrence, error) {
		var schedule projectScheduleDoc
		filter, pipeline := calendarClaimStatement(cutoff)
		opts := options.FindOneAndUpdate().SetSort(bson.D{{Key: "next_run_at", Value: 1}, {Key: "_id", Value: 1}}).SetReturnDocument(options.After)
		if err := r.db.Collection(projectSchedules).FindOneAndUpdate(ctx, filter, pipeline, opts).Decode(&schedule); err != nil {
			return zero, err
		}
		return r.claimProjectSchedule(ctx, schedule)
	})
	if errors.Is(err, mongo.ErrNoDocuments) {
		return zero, false, nil
	}
	return result, err == nil && result.Status == "claimed", err
}

func (r *ProjectSchedulesRepo) claimProjectSchedule(ctx context.Context, schedule projectScheduleDoc) (schedulestore.ProjectOccurrence, error) {
	id := schedulestore.ProjectOccurrenceID{Schedule: schedule.Key, DueAt: schedule.NextRunAt}
	var previous schedulestore.ProjectOccurrence
	err := r.db.Collection(projectOccurrences).FindOne(ctx, idFilter(id)).Decode(&previous)
	if err == nil {
		if previous.Version != schedule.Version || previous.Status != "claimed" || previous.Generation >= schedule.Generation {
			return previous, errors.New("inconsistent MongoDB project schedule occurrence")
		}
		previous.Generation = schedule.Generation
		_, err = r.db.Collection(projectOccurrences).UpdateOne(ctx, idFilter(id),
			setFields(bson.D{{Key: "generation", Value: previous.Generation}}))
		return previous, err
	}
	if !errors.Is(err, mongo.ErrNoDocuments) {
		return previous, err
	}

	occurrence := schedulestore.ProjectOccurrence{ID: id, Version: schedule.Version, Generation: schedule.Generation,
		ActorID: schedule.ActorID, WorkflowID: schedule.WorkflowID, RunnerID: schedule.RunnerID, Status: "claimed"}
	candidate, scanned, err := r.nextProjectScheduleIssue(ctx, schedule)
	if err != nil {
		return occurrence, err
	}
	if _, err := r.db.Collection(projectSchedules).UpdateOne(ctx, idFilter(schedule.Key),
		setFields(bson.D{{Key: "scan_after", Value: scanned}})); err != nil {
		return occurrence, err
	}
	if candidate.ID != "" {
		authority := RunsRepo{db: r.db}
		workflow, err := authority.lockPublishedCalendarWorkflow(ctx, schedule.ProjectID, schedule.WorkflowID)
		if errors.Is(err, issuestore.ErrDispatchBlocked) {
			occurrence.Status, occurrence.Reason = "failed", "unsupported_execution"
		} else if err != nil {
			return occurrence, err
		} else {
			occurrence.IssueID, occurrence.SourceDigest = candidate.ID, digestBytes(candidate.Payload)
			occurrence.FlowVersion, occurrence.FlowRevision = workflow.Version, workflow.Revision
			occurrence.DispatchKey = "project-schedule-" + digestBytes(fmt.Appendf(nil, "%q/%q/%d", schedule.ProjectID, schedule.ID, id.DueAt.UnixMilli()))
			occurrence.Fingerprint = digestBytes(fmt.Appendf(nil, "%s/%d/%d/%q/%q/%q/%s/%d/%d",
				occurrence.DispatchKey, schedule.Version, schedule.ActorID, candidate.ID, schedule.WorkflowID, schedule.RunnerID,
				occurrence.SourceDigest, occurrence.FlowVersion, occurrence.FlowRevision))
		}
	} else {
		occurrence.Status, occurrence.Reason = "skipped", "no_eligible_issue"
		if scanned != 0 {
			occurrence.Reason = "scan_window_exhausted"
		}
	}
	if _, err := r.db.Collection(projectOccurrences).InsertOne(ctx, occurrence); err != nil {
		return occurrence, err
	}
	if occurrence.Status != "claimed" {
		err = r.finishProjectSchedule(ctx, schedule, occurrence, occurrence.Status, occurrence.Reason, "", "")
	}
	return occurrence, err
}

func (r *ProjectSchedulesRepo) nextProjectScheduleIssue(ctx context.Context, schedule projectScheduleDoc) (issueDoc, int, error) {
	// Limit the BSON examined per occurrence. The cursor persists across slots
	// so a long prefix of settled Issues cannot starve later pending work.
	filter := bson.D{{Key: "project_id", Value: schedule.ProjectID},
		{Key: "number", Value: bson.D{{Key: "$gt", Value: schedule.ScanAfter}}}}
	opts := options.Find().SetSort(bson.D{{Key: "number", Value: 1}, {Key: "_id", Value: 1}}).SetLimit(projectIssueScanLimit)
	cursor, err := r.db.Collection(issueEntries).Find(ctx, filter, opts)
	if err != nil {
		return issueDoc{}, 0, err
	}
	defer cursor.Close(ctx)
	count, last := 0, 0
	for cursor.Next(ctx) {
		var doc issueDoc
		if err := cursor.Decode(&doc); err != nil {
			return issueDoc{}, 0, err
		}
		count++
		last = doc.Number
		issue, err := doc.issue()
		if err != nil {
			return issueDoc{}, 0, err
		}
		if !doc.Deleting && issue.LatestTaskID == "" && issuestore.EligibleCalendarIssue(issue) {
			return doc, last, nil
		}
	}
	if count < projectIssueScanLimit {
		last = 0
	}
	return issueDoc{}, last, cursor.Err()
}

func (r *ProjectSchedulesRepo) lockProjectScheduleOccurrence(ctx context.Context, lease schedulestore.ProjectScheduleLease) (projectScheduleDoc, schedulestore.ProjectOccurrence, error) {
	var schedule projectScheduleDoc
	var occurrence schedulestore.ProjectOccurrence
	filter := calendarLeaseFilter(lease.ID.Schedule, lease.ID.DueAt, lease.Generation)
	err := r.db.Collection(projectSchedules).FindOneAndUpdate(ctx, filter, calendarLeaseFence(),
		options.FindOneAndUpdate().SetReturnDocument(options.After)).Decode(&schedule)
	if err == nil {
		err = r.db.Collection(projectOccurrences).FindOne(ctx, idFilter(lease.ID)).Decode(&occurrence)
	}
	if errors.Is(err, mongo.ErrNoDocuments) || err == nil && (occurrence.Version != schedule.Version ||
		occurrence.Generation != lease.Generation || occurrence.Status != "claimed") {
		return schedule, occurrence, schedulestore.ErrProjectScheduleLeaseLost
	}
	return schedule, occurrence, err
}

func (r *ProjectSchedulesRepo) FailProjectScheduleOccurrence(ctx context.Context, lease schedulestore.ProjectScheduleLease, reason string) error {
	_, err := transaction(ctx, r.db.Client(), func(ctx context.Context) (struct{}, error) {
		schedule, occurrence, err := r.lockProjectScheduleOccurrence(ctx, lease)
		if err != nil {
			return struct{}{}, err
		}
		status := "failed"
		if reason == "already_started" || reason == "issue_ineligible" {
			status = "skipped"
		}
		return struct{}{}, r.finishProjectSchedule(ctx, schedule, occurrence, status, reason, "", "")
	})
	return err
}

func (r *ProjectSchedulesRepo) finishProjectSchedule(ctx context.Context, schedule projectScheduleDoc, occurrence schedulestore.ProjectOccurrence,
	status, reason, taskID, runID string,
) error {
	next, err := cronexpr.Next(schedule.Cron, laterCalendarTime(schedule.CheckedAt, occurrence.ID.DueAt))
	if err != nil {
		return err
	}
	outcome := bson.D{{Key: "status", Value: status}, {Key: "reason", Value: reason},
		{Key: "task_id", Value: taskID}, {Key: "run_id", Value: runID}, {Key: "finished_at", Value: schedule.CheckedAt}}
	if _, err := r.db.Collection(projectOccurrences).UpdateOne(ctx, idFilter(occurrence.ID), setFields(outcome)); err != nil {
		return err
	}
	_, err = r.db.Collection(projectSchedules).UpdateOne(ctx, idFilter(schedule.Key),
		setFields(bson.D{{Key: "next_run_at", Value: next}, {Key: "lease_until", Value: time.Time{}}}))
	return err
}

func (r *ProjectSchedulesRepo) projectScheduleDispatchInTransaction(ctx context.Context, command issuestore.DispatchCommand, run domain.Run) (projectScheduleDoc, schedulestore.ProjectOccurrence, error) {
	schedule, occurrence, err := r.lockProjectScheduleOccurrence(ctx, *command.ProjectSchedule)
	if err != nil {
		return schedule, occurrence, err
	}
	if !matchProjectScheduleDispatch(occurrence, command) || occurrence.WorkflowID != run.WorkflowID ||
		occurrence.RunnerID != run.ExecutionContext.ExecutionRunnerID ||
		occurrence.FlowVersion != run.WorkflowSnapshot.Version || occurrence.FlowRevision != run.WorkflowSnapshot.Revision {
		return schedule, occurrence, runstore.ErrRunDispatchConflict
	}
	authority := RunsRepo{db: r.db}
	if err := authority.lockCalendarAccounts(ctx, occurrence.ActorID, run.ExecutionContext.ResponsibleUserID); err != nil {
		return schedule, occurrence, err
	}
	return schedule, occurrence, authority.lockCalendarWorkflow(ctx, schedule.ProjectID, schedule.WorkflowID, run)
}

// The dispatch transaction already holds the project's write fence. Repository
// moves, deletion and default changes take that same fence. Rebuild the
// expected snapshots here so a stale prepared checkout cannot be published.
func (r *ProjectSchedulesRepo) checkProjectScheduleRepositories(ctx context.Context, issue domain.Issue, run domain.Run, dispatchKey string) error {
	ids := issue.EffectiveRepositoryIDs()
	if len(ids) == 0 {
		var project projectDoc
		if err := r.db.Collection(projectEntries).FindOne(ctx, idFilter(issue.ProjectID)).Decode(&project); err != nil {
			return err
		}
		current, err := project.fullProject()
		if err != nil {
			return err
		}
		if id := strings.TrimSpace(current.DefaultRepositoryID); id != "" {
			ids = []string{id}
		}
	}
	if len(ids) != len(run.RepositoryContexts()) {
		return issuestore.ErrDispatchSourceChanged
	}
	selected := make([]domain.RepositoryContext, 0, len(ids))
	definitions := make(map[string]domain.Repository, len(ids))
	for _, id := range ids {
		definition, err := readRepository(ctx, r.db, id)
		if errors.Is(err, mongo.ErrNoDocuments) || err == nil && definition.ProjectID != issue.ProjectID {
			return issuestore.ErrDispatchSourceChanged
		}
		if err != nil {
			return err
		}
		definitions[id] = definition
		branch := issue.WorkBranchForRepository(id)
		selected = append(selected, domain.RepositoryContext{RepositoryID: id, WorkBranch: branch, RequireExistingWorkBranch: branch != ""})
	}
	snapshots, err := gitcredentialstore.FreezeFixedRepositories(issue.ProjectID, dispatchKey, selected,
		func(id string) (domain.Repository, bool) {
			repo, ok := definitions[id]
			return repo, ok
		})
	if err != nil || !slices.Equal(snapshots, run.RepositoryContexts()) {
		return issuestore.ErrDispatchSourceChanged
	}
	return nil
}

func matchProjectScheduleDispatch(occurrence schedulestore.ProjectOccurrence, command issuestore.DispatchCommand) bool {
	return occurrence.ID.Schedule == command.ProjectSchedule.ID.Schedule &&
		occurrence.ID.DueAt.Equal(command.ProjectSchedule.ID.DueAt) &&
		occurrence.Generation == command.ProjectSchedule.Generation && command.TriggerOrigin == "timer" &&
		occurrence.ID.Schedule.ScheduleID == command.ScheduleJobID && occurrence.ID.Schedule.ProjectID == command.ProjectID &&
		occurrence.IssueID == command.IssueID && occurrence.ActorID == command.ActorID && occurrence.DispatchKey == command.Key &&
		occurrence.Fingerprint == command.Fingerprint && occurrence.SourceDigest == command.SourceDigest
}

func (r *ProjectSchedulesRepo) verifyProjectScheduleReplay(ctx context.Context, command issuestore.DispatchCommand, receipt issueDispatchReceipt) error {
	var occurrence schedulestore.ProjectOccurrence
	err := r.db.Collection(projectOccurrences).FindOne(ctx, idFilter(command.ProjectSchedule.ID)).Decode(&occurrence)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return runstore.ErrRunDispatchConflict
	}
	if err != nil {
		return err
	}
	if !matchProjectScheduleDispatch(occurrence, command) || occurrence.Status != "succeeded" ||
		occurrence.TaskID != receipt.TaskID || occurrence.RunID != receipt.RunID {
		return runstore.ErrRunDispatchConflict
	}
	return nil
}
