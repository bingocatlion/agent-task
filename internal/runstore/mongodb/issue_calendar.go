// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"agentflow/internal/cronexpr"
	"agentflow/internal/domain"
	"agentflow/internal/issuestore"
	"agentflow/internal/runnerstore"
	"agentflow/internal/runstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const (
	issueSchedules   = "execution_issue_schedules"
	issueOccurrences = "execution_issue_occurrences"
	calendarLeaseMS  = 45000
)

var scheduleIDPattern = regexp.MustCompile(`^[a-z0-9_-]{1,80}$`)
var _ issuestore.IssueCalendar = (*RunsRepo)(nil)

type issueScheduleDoc struct {
	issuestore.IssueSchedule `bson:",inline"`
	Generation               int64     `bson:"generation"`
	LeaseUntil               time.Time `bson:"lease_until"`
	LastDueAt                time.Time `bson:"last_due_at"`
	CheckedAt                time.Time `bson:"checked_at,omitempty"`
}

func (r *RunsRepo) SaveIssueSchedule(ctx context.Context, request issuestore.IssueSchedule) (issuestore.IssueSchedule, error) {
	var zero issuestore.IssueSchedule
	if !scheduleIDPattern.MatchString(request.ID) || request.ProjectID == "" || request.ActorID <= 0 ||
		request.IssueID == "" || request.RunnerID == "" || request.WorkflowID == "" || request.Version < 0 {
		return zero, issuestore.ErrCalendarChanged
	}
	request.Cron = strings.TrimSpace(request.Cron)
	now, err := r.calendarServerTime(ctx)
	if err != nil {
		return zero, err
	}
	return transaction(ctx, r.db.Client(), func(ctx context.Context) (issuestore.IssueSchedule, error) {
		project, err := r.lockDispatchProject(ctx, request.ProjectID, request.ActorID)
		if err != nil {
			return zero, err
		}
		var old issueScheduleDoc
		err = r.db.Collection(issueSchedules).FindOne(ctx, idFilter(request.ID)).Decode(&old)
		exists := err == nil
		if err != nil && !errors.Is(err, mongo.ErrNoDocuments) {
			return zero, err
		}
		if exists && (old.ProjectID != request.ProjectID || old.Version != request.Version) ||
			!exists && request.Version != 0 {
			return zero, issuestore.ErrCalendarChanged
		}
		if request.Enabled {
			issues := IssuesRepo{db: r.db}
			doc, err := issues.lockIssueDispatchSource(ctx, issuestore.DispatchIntent{IssueID: request.IssueID, ProjectID: request.ProjectID})
			if err != nil {
				return zero, err
			}
			issue, err := doc.issue()
			if err != nil {
				return zero, err
			}
			if !issuestore.EligibleCalendarIssue(issue) {
				return zero, issuestore.ErrDispatchBlocked
			}
			principal := issuestore.DispatchPrincipal(issue, request.WorkflowID, project.OwnerID)
			runners := RunnersRepo{db: r.db}
			runner, err := runners.lockActiveRunner(ctx, request.RunnerID)
			if errors.Is(err, runnerstore.ErrNotFound) || err == nil &&
				(!runnerstore.WritableProject(project, request.ProjectID, principal) || !runnerstore.SharedByWritableOwner(runner, project)) {
				return zero, runstore.ErrRunTargetDenied
			}
			if err != nil {
				return zero, err
			}
		}
		saved := request
		saved.Version++
		saved.NextRunAt = time.Time{}
		if saved.Enabled {
			anchor := now
			if old.LastDueAt.After(anchor) {
				anchor = old.LastDueAt
			}
			saved.NextRunAt, err = cronexpr.Next(saved.Cron, anchor)
			if err != nil {
				return zero, err
			}
		}
		document := issueScheduleDoc{IssueSchedule: saved, Generation: old.Generation, LastDueAt: old.LastDueAt}
		if !exists {
			_, err := r.db.Collection(issueSchedules).InsertOne(ctx, document)
			if mongo.IsDuplicateKeyError(err) {
				return zero, errWriteRace
			}
			return saved, err
		}
		if _, err := r.db.Collection(issueSchedules).ReplaceOne(ctx, scheduleScope(old.ID, old.ProjectID), document); err != nil {
			return zero, err
		}
		occurrence := issuestore.OccurrenceID{ScheduleID: old.ID, DueAt: old.NextRunAt}
		filter := append(idFilter(occurrence), bson.E{Key: "status", Value: "claimed"}, bson.E{Key: "project_id", Value: old.ProjectID})
		_, err = r.db.Collection(issueOccurrences).UpdateOne(ctx, filter, bson.D{
			{Key: "$set", Value: bson.D{{Key: "status", Value: "canceled"}, {Key: "reason", Value: "schedule_changed"}}},
			{Key: "$currentDate", Value: bson.D{{Key: "finished_at", Value: true}}},
		})
		return saved, err
	})
}

func (r *RunsRepo) ListIssueSchedules(ctx context.Context, projectID string) ([]issuestore.IssueSchedule, error) {
	cursor, err := r.db.Collection(issueSchedules).Find(ctx, bson.D{{Key: "project_id", Value: projectID}},
		options.Find().SetSort(bson.D{{Key: "_id", Value: 1}}).SetLimit(100))
	if err != nil {
		return nil, err
	}
	var schedules = make([]issuestore.IssueSchedule, 0)
	err = cursor.All(ctx, &schedules)
	return schedules, err
}

func (r *RunsRepo) ListIssueOccurrences(ctx context.Context, projectID, id string) ([]issuestore.IssueOccurrence, error) {
	cursor, err := r.db.Collection(issueOccurrences).Find(ctx,
		bson.D{{Key: "project_id", Value: projectID}, {Key: "_id.schedule_id", Value: id}},
		options.Find().SetSort(bson.D{{Key: "_id.due_at", Value: -1}}).SetLimit(100))
	if err != nil {
		return nil, err
	}
	var occurrences = make([]issuestore.IssueOccurrence, 0)
	err = cursor.All(ctx, &occurrences)
	return occurrences, err
}

func (r *RunsRepo) ClaimIssueOccurrence(ctx context.Context) (issuestore.IssueOccurrence, bool, error) {
	cutoff, err := r.calendarServerTime(ctx)
	if err != nil {
		return issuestore.IssueOccurrence{}, false, err
	}
	claimed, err := transaction(ctx, r.db.Client(), func(ctx context.Context) (issuestore.IssueOccurrence, error) {
		var schedule issueScheduleDoc
		filter, pipeline := calendarClaimStatement(cutoff)
		opts := options.FindOneAndUpdate().SetSort(bson.D{{Key: "next_run_at", Value: 1}, {Key: "_id", Value: 1}}).SetReturnDocument(options.After)
		if err := r.db.Collection(issueSchedules).FindOneAndUpdate(ctx, filter, pipeline, opts).Decode(&schedule); err != nil {
			return issuestore.IssueOccurrence{}, err
		}
		return r.claimCalendarOccurrence(ctx, schedule)
	})
	if errors.Is(err, mongo.ErrNoDocuments) {
		return issuestore.IssueOccurrence{}, false, nil
	}
	return claimed, err == nil, err
}

func calendarClaimStatement(cutoff time.Time) (bson.D, mongo.Pipeline) {
	filter := bson.D{{Key: "enabled", Value: true}, {Key: "next_run_at", Value: bson.D{{Key: "$lte", Value: cutoff}}},
		{Key: "$expr", Value: bson.D{{Key: "$and", Value: bson.A{
			bson.D{{Key: "$lte", Value: bson.A{"$next_run_at", "$$NOW"}}},
			bson.D{{Key: "$lte", Value: bson.A{"$lease_until", "$$NOW"}}},
		}}}}}
	fields := bson.D{
		{Key: "generation", Value: bson.D{{Key: "$add", Value: bson.A{"$generation", 1}}}},
		{Key: "lease_until", Value: bson.D{{Key: "$add", Value: bson.A{"$$NOW", calendarLeaseMS}}}},
		{Key: "last_due_at", Value: "$next_run_at"},
		{Key: "checked_at", Value: "$$NOW"},
	}
	return filter, mongo.Pipeline{setFields(fields)}
}

func (r *RunsRepo) calendarServerTime(ctx context.Context) (time.Time, error) {
	ctx, stop := context.WithTimeout(ctx, operationTimeout)
	defer stop()
	var clock struct {
		Now time.Time `bson:"localTime"`
	}
	if err := r.db.RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).Decode(&clock); err != nil {
		return time.Time{}, err
	}
	if clock.Now.IsZero() {
		return time.Time{}, errors.New("MongoDB calendar server did not provide a clock")
	}
	return clock.Now.UTC(), nil
}

func (r *RunsRepo) claimCalendarOccurrence(ctx context.Context, schedule issueScheduleDoc) (issuestore.IssueOccurrence, error) {
	id := issuestore.OccurrenceID{ScheduleID: schedule.ID, DueAt: schedule.NextRunAt}
	var result issuestore.IssueOccurrence
	err := r.db.Collection(issueOccurrences).FindOne(ctx, idFilter(id)).Decode(&result)
	if err == nil {
		if result.Version != schedule.Version || result.Status != "claimed" || result.Generation >= schedule.Generation {
			return issuestore.IssueOccurrence{}, errors.New("inconsistent MongoDB calendar occurrence")
		}
		result.Generation = schedule.Generation
		_, err := r.db.Collection(issueOccurrences).UpdateOne(ctx, idFilter(id), bson.D{
			{Key: "$set", Value: bson.D{{Key: "generation", Value: result.Generation}}},
		})
		return result, err
	}
	if !errors.Is(err, mongo.ErrNoDocuments) {
		return issuestore.IssueOccurrence{}, err
	}
	job := schedule.IssueSchedule
	key := fmt.Sprintf("calendar-%x", sha256.Sum256(fmt.Appendf(nil, "%q/%q/%d", job.ProjectID, job.ID, job.NextRunAt.UnixMilli())))
	fingerprint := fmt.Sprintf("%x", sha256.Sum256(fmt.Appendf(nil, "%s/%d/%d/%q/%q/%q", key, job.Version,
		job.ActorID, job.IssueID, job.WorkflowID, job.RunnerID)))
	result = issuestore.IssueOccurrence{ID: id, ProjectID: job.ProjectID, WorkflowID: job.WorkflowID, RunnerID: job.RunnerID,
		Version: job.Version, Generation: schedule.Generation, Status: "claimed", Intent: issuestore.DispatchIntent{
			IssueID: job.IssueID, ProjectID: job.ProjectID, Key: key, Fingerprint: fingerprint, ActorID: job.ActorID, Mode: "scheduled",
		}}
	_, err = r.db.Collection(issueOccurrences).InsertOne(ctx, result)
	return result, err
}

func (r *RunsRepo) PrepareIssueOccurrence(ctx context.Context, lease issuestore.CalendarLease, digest string, principal int64,
	flowVersion, flowRevision int,
) (issuestore.IssueOccurrence, error) {
	if _, ok := validSHA256Digest(digest); !ok || principal <= 0 || flowVersion <= 0 || flowRevision <= 0 {
		return issuestore.IssueOccurrence{}, issuestore.ErrDispatchSourceChanged
	}
	return transaction(ctx, r.db.Client(), func(ctx context.Context) (issuestore.IssueOccurrence, error) {
		_, occurrence, err := r.lockCalendarOccurrence(ctx, lease)
		if err != nil {
			return occurrence, err
		}
		if occurrence.SourceDigest != "" {
			if occurrence.SourceDigest != digest || occurrence.Principal != principal ||
				occurrence.FlowVersion != flowVersion || occurrence.FlowRevision != flowRevision {
				return occurrence, issuestore.ErrDispatchSourceChanged
			}
			return occurrence, nil
		}
		occurrence.SourceDigest, occurrence.Principal = digest, principal
		occurrence.FlowVersion, occurrence.FlowRevision = flowVersion, flowRevision
		_, err = r.db.Collection(issueOccurrences).UpdateOne(ctx, idFilter(lease.ID), bson.D{{Key: "$set", Value: bson.D{
			{Key: "source_digest", Value: digest}, {Key: "principal", Value: principal},
			{Key: "workflow_version", Value: flowVersion}, {Key: "workflow_revision", Value: flowRevision},
		}}})
		return occurrence, err
	})
}

func (r *RunsRepo) lockCalendarOccurrence(ctx context.Context, lease issuestore.CalendarLease) (issueScheduleDoc, issuestore.IssueOccurrence, error) {
	var schedule issueScheduleDoc
	var occurrence issuestore.IssueOccurrence
	filter := calendarLeaseFilter(lease.ID.ScheduleID, lease.ID.DueAt, lease.Generation)
	err := r.db.Collection(issueSchedules).FindOneAndUpdate(ctx, filter, calendarLeaseFence(),
		options.FindOneAndUpdate().SetReturnDocument(options.After)).Decode(&schedule)
	if err == nil {
		err = r.db.Collection(issueOccurrences).FindOne(ctx, idFilter(lease.ID)).Decode(&occurrence)
	}
	if errors.Is(err, mongo.ErrNoDocuments) || err == nil && (occurrence.Generation != lease.Generation || occurrence.Status != "claimed" ||
		occurrence.Version != schedule.Version || occurrence.ProjectID != schedule.ProjectID) {
		return schedule, occurrence, issuestore.ErrCalendarLost
	}
	return schedule, occurrence, err
}

func calendarLeaseFilter(id any, dueAt time.Time, generation int64) bson.D {
	return append(idFilter(id), bson.E{Key: "enabled", Value: true}, bson.E{Key: "generation", Value: generation},
		bson.E{Key: "next_run_at", Value: dueAt},
		bson.E{Key: "$expr", Value: bson.D{{Key: "$gt", Value: bson.A{"$lease_until", "$$NOW"}}}})
}

func calendarLeaseFence() mongo.Pipeline {
	return mongo.Pipeline{setFields(bson.D{{Key: "checked_at", Value: "$$NOW"}, {Key: "calendar_fence", Value: bson.NewObjectID()}})}
}

func (r *RunsRepo) FailIssueOccurrence(ctx context.Context, lease issuestore.CalendarLease, reason string) error {
	_, err := transaction(ctx, r.db.Client(), func(ctx context.Context) (struct{}, error) {
		schedule, _, err := r.lockCalendarOccurrence(ctx, lease)
		if err != nil {
			return struct{}{}, err
		}
		status := "failed"
		if reason == "already_started" || reason == "issue_ineligible" {
			status = "skipped"
		}
		return struct{}{}, r.finishCalendarOccurrence(ctx, schedule, lease.ID, status, reason, "", "")
	})
	return err
}

func (r *RunsRepo) finishCalendarOccurrence(ctx context.Context, schedule issueScheduleDoc, id issuestore.OccurrenceID, status, reason, taskID, runID string) error {
	next, err := cronexpr.Next(schedule.Cron, laterCalendarTime(schedule.CheckedAt, id.DueAt))
	if err != nil {
		return err
	}
	if _, err := r.db.Collection(issueOccurrences).UpdateOne(ctx, idFilter(id), bson.D{{Key: "$set", Value: bson.D{
		{Key: "status", Value: status}, {Key: "reason", Value: reason}, {Key: "task_id", Value: taskID},
		{Key: "run_id", Value: runID}, {Key: "finished_at", Value: schedule.CheckedAt},
	}}}); err != nil {
		return err
	}
	_, err = r.db.Collection(issueSchedules).UpdateOne(ctx, idFilter(schedule.ID), bson.D{{Key: "$set", Value: bson.D{
		{Key: "next_run_at", Value: next}, {Key: "lease_until", Value: time.Time{}},
	}}})
	return err
}

func laterCalendarTime(first, second time.Time) time.Time {
	if second.After(first) {
		return second
	}
	return first
}

func scheduleScope(id, projectID string) bson.D {
	return append(idFilter(id), bson.E{Key: "project_id", Value: projectID})
}

func (r *RunsRepo) calendarDispatchInTransaction(ctx context.Context, command issuestore.DispatchCommand, run domain.Run,
) (issueScheduleDoc, error) {
	if command.Calendar == nil || command.ScheduleJobID != command.Calendar.ID.ScheduleID || command.Mode != "scheduled" {
		return issueScheduleDoc{}, runstore.ErrRunDispatchRequired
	}
	schedule, occurrence, err := r.lockCalendarOccurrence(ctx, *command.Calendar)
	if err != nil {
		return schedule, err
	}
	if occurrence.Intent != command.DispatchIntent || occurrence.RunnerID != run.ExecutionContext.ExecutionRunnerID ||
		occurrence.WorkflowID != run.WorkflowID || occurrence.SourceDigest != command.SourceDigest ||
		occurrence.Principal != run.ExecutionContext.ResponsibleUserID || occurrence.FlowVersion != run.WorkflowSnapshot.Version ||
		occurrence.FlowRevision != run.WorkflowSnapshot.Revision {
		return schedule, runstore.ErrRunDispatchConflict
	}
	return schedule, r.lockCalendarAccounts(ctx, occurrence.Intent.ActorID, occurrence.Principal)
}

func (r *RunsRepo) lockCalendarAccounts(ctx context.Context, accounts ...int64) error {
	for _, account := range accounts {
		result, err := r.db.Collection(accountEntries).UpdateOne(ctx, idFilter(account),
			bson.D{{Key: "$set", Value: bson.D{{Key: "calendar_fence", Value: bson.NewObjectID()}}}})
		if err != nil {
			return err
		}
		if result.MatchedCount != 1 {
			return runstore.ErrRunDispatchForbidden
		}
	}
	return nil
}

func (r *RunsRepo) lockPublishedCalendarWorkflow(ctx context.Context, projectID, workflowID string) (domain.WorkflowDefinition, error) {
	workflows := WorkflowsRepo{db: r.db}
	doc, err := workflows.lockWorkflowDoc(ctx, workflowKey{ID: workflowID})
	if errors.Is(err, mongo.ErrNoDocuments) {
		return domain.WorkflowDefinition{}, issuestore.ErrDispatchBlocked
	}
	if err != nil {
		return domain.WorkflowDefinition{}, err
	}
	wf, err := doc.definition()
	if err != nil {
		return domain.WorkflowDefinition{}, err
	}
	if wf.ProjectID != projectID || wf.Status != "published" || wf.Generic {
		return domain.WorkflowDefinition{}, issuestore.ErrDispatchBlocked
	}
	return wf, nil
}

func (r *RunsRepo) lockCalendarWorkflow(ctx context.Context, projectID, workflowID string, run domain.Run) error {
	wf, err := r.lockPublishedCalendarWorkflow(ctx, projectID, workflowID)
	if err != nil {
		return err
	}
	if wf.Version != run.WorkflowSnapshot.Version || wf.Revision != run.WorkflowSnapshot.Revision {
		return issuestore.ErrDispatchSourceChanged
	}
	return nil
}

func (r *RunsRepo) verifyCalendarReplay(ctx context.Context, command issuestore.DispatchCommand, receipt issueDispatchReceipt) error {
	var occurrence issuestore.IssueOccurrence
	err := r.db.Collection(issueOccurrences).FindOne(ctx, idFilter(command.Calendar.ID)).Decode(&occurrence)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return runstore.ErrRunDispatchConflict
	}
	if err != nil {
		return err
	}
	if occurrence.Status != "succeeded" || occurrence.Generation != command.Calendar.Generation ||
		occurrence.Intent != command.DispatchIntent || occurrence.SourceDigest != command.SourceDigest ||
		occurrence.TaskID != receipt.TaskID || occurrence.RunID != receipt.RunID {
		return runstore.ErrRunDispatchConflict
	}
	return nil
}
