// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"agentflow/internal/cronexpr"
	"agentflow/internal/issuestore"
	"agentflow/internal/runnerstore"
	"agentflow/internal/runstore"

	"github.com/gocql/gocql"
)

func (r *IssueCalendar) SaveIssueSchedule(ctx context.Context, request issuestore.IssueSchedule) (issuestore.IssueSchedule, error) {
	var zero issuestore.IssueSchedule
	request.Cron = strings.TrimSpace(request.Cron)
	if !validIssueCalendarSchedule(request) || request.Version == math.MaxInt64 {
		return zero, issuestore.ErrCalendarChanged
	}
	if _, err := cronexpr.Parse(request.Cron); err != nil {
		return zero, err
	}
	ctx, stop := context.WithTimeout(ctx, commandTimeout)
	defer stop()
	intent := issuestore.DispatchIntent{IssueID: request.IssueID, ProjectID: request.ProjectID, ActorID: request.ActorID}
	for range issueMutationAttempts {
		project, err := r.issues.dispatchGrant(ctx, intent, r.allowlisted)
		if err != nil {
			return zero, err
		}
		head, found, err := r.readHead(ctx, request.ID)
		if err != nil {
			return zero, err
		}
		if !found {
			if request.Version != 0 {
				return zero, issuestore.ErrCalendarChanged
			}
			if request.Enabled {
				if err := r.checkScheduleTarget(ctx, request, intent, project); err != nil {
					return zero, err
				}
			}
			if err := r.reserveScheduleID(ctx, request.ID, request.ProjectID); err != nil {
				return zero, err
			}
			continue
		}
		if head.Schedule.ProjectID != request.ProjectID || head.Schedule.Version != request.Version {
			return zero, issuestore.ErrCalendarChanged
		}
		if request.Enabled {
			if err := r.checkScheduleTarget(ctx, request, intent, project); err != nil {
				return zero, err
			}
		}
		next := head
		next.Schedule = request
		next.Schedule.Version++
		next.Schedule.NextRunAt = time.Time{}
		next.LeaseUntilMS = 0
		if next.Schedule.Enabled {
			next.Schedule.NextRunAt, err = cronexpr.Next(request.Cron, calendarAnchor(head))
			if err != nil {
				return zero, err
			}
		}
		var canceled *issueCalendarOccurrence
		if head.LeaseUntilMS > 0 {
			occurrence, err := r.currentOccurrence(ctx, head)
			if err != nil {
				if errors.Is(err, issuestore.ErrCalendarLost) {
					continue
				}
				return zero, err
			}
			if occurrence.AuthorizedRevision != 0 {
				return zero, ErrIssueCalendarPublicationPending
			}
			occurrence.Value.Status, occurrence.Value.Reason, occurrence.Value.FinishedAt = "canceled", "schedule_changed", calendarAnchor(head)
			canceled = &occurrence
		}
		if head.Schedule.Version == 0 {
			next.ProjectOp, err = r.stageCalendarProject(ctx, head)
			if errors.Is(err, issuestore.ErrCalendarChanged) {
				continue
			}
			if err != nil {
				return zero, err
			}
		}
		confirmation, err := r.issues.dispatchGrant(ctx, intent, r.allowlisted)
		if err != nil {
			return zero, err
		}
		if confirmation.version != project.version || confirmation.rosterVersion != project.rosterVersion {
			continue
		}
		applied, err := r.changeDue(ctx, head, next, canceled, calendarHeadCurrent)
		if err != nil || applied {
			return next.Schedule, err
		}
	}
	return zero, issuestore.ErrCalendarChanged
}

func (r *IssueCalendar) checkScheduleTarget(ctx context.Context, job issuestore.IssueSchedule, intent issuestore.DispatchIntent, project projectRecord) error {
	issue, _, err := r.issues.IssueDispatchSource(ctx, intent.IssueID, intent.ProjectID)
	if err != nil {
		return err
	}
	if !issuestore.EligibleCalendarIssue(issue) {
		return issuestore.ErrDispatchBlocked
	}
	heads, err := r.workflows.heads(ctx, job.WorkflowID)
	if err != nil {
		return err
	}
	workflow := heads.effective()
	if !workflow.live() || workflow.generic || workflow.project != job.ProjectID {
		return issuestore.ErrDispatchBlocked
	}
	definition, err := workflow.definition()
	if err != nil {
		return err
	}
	if definition.Status != "published" {
		return issuestore.ErrDispatchBlocked
	}
	principal := issuestore.DispatchPrincipal(issue, job.WorkflowID, project.ownerID)
	membership := project.membership()
	registry := r.runners
	runner, err := registry.readRunner(ctx, job.RunnerID, true)
	if errors.Is(err, runnerstore.ErrNotFound) || err == nil && (runner.state != runnerRegistryActive ||
		!runnerstore.WritableProject(membership, job.ProjectID, principal) || !runnerstore.SharedByWritableOwner(runner.runner(), membership)) {
		return runstore.ErrRunTargetDenied
	}
	if err != nil {
		return err
	}
	for _, userID := range []int64{principal, runner.ownerID} {
		active, err := registry.runnerOwnerActive(ctx, userID)
		if err != nil {
			return err
		}
		if !active {
			return runstore.ErrRunTargetDenied
		}
	}
	return nil
}

func calendarAnchor(head issueCalendarHead) time.Time {
	if last := time.UnixMilli(head.LastDueMS).UTC(); last.After(head.now) {
		return last
	}
	return head.now
}

func issueCalendarIntentKey(project, schedule string, due int64) string {
	digest := sha256.Sum256(fmt.Appendf(nil, "%q/%q/%d", project, schedule, due))
	return fmt.Sprintf("calendar:%x", digest)
}

func issueCalendarIntent(job issuestore.IssueSchedule) issuestore.DispatchIntent {
	key := issueCalendarIntentKey(job.ProjectID, job.ID, job.NextRunAt.UnixMilli())
	digest := sha256.Sum256(fmt.Appendf(nil, "%s/%d/%d/%q/%q/%q", key, job.Version, job.ActorID, job.IssueID, job.WorkflowID, job.RunnerID))
	return issuestore.DispatchIntent{IssueID: job.IssueID, ProjectID: job.ProjectID, Key: key, Fingerprint: fmt.Sprintf("%x", digest),
		Mode: "scheduled", ActorID: job.ActorID}
}

func (r *IssueCalendar) claimFromHead(ctx context.Context, head issueCalendarHead) (issuestore.IssueOccurrence, bool, error) {
	var zero issuestore.IssueOccurrence
	job := head.Schedule
	if !job.Enabled || head.readyMS > head.now.UnixMilli() {
		return zero, false, nil
	}
	if head.Generation == math.MaxInt64 {
		return zero, false, errIssueCalendarRecord
	}
	next := head
	next.Generation++
	next.LeaseUntilMS = head.now.Add(issueCalendarLease).UnixMilli()
	next.LastDueMS = job.NextRunAt.UnixMilli()
	var occurrence issueCalendarOccurrence
	if head.LeaseUntilMS == 0 {
		occurrence = issueCalendarOccurrence{Value: issuestore.IssueOccurrence{
			ID: issuestore.OccurrenceID{ScheduleID: job.ID, DueAt: job.NextRunAt}, ProjectID: job.ProjectID,
			WorkflowID: job.WorkflowID, RunnerID: job.RunnerID, Version: job.Version, Status: "claimed",
		}, Intent: issueCalendarIntent(job)}
	} else {
		previous, err := r.currentOccurrence(ctx, head)
		if err != nil {
			if errors.Is(err, issuestore.ErrCalendarLost) {
				stored, found, readErr := r.readHead(ctx, job.ID)
				if readErr != nil || found && stored.revision != head.revision {
					return zero, false, readErr
				}
				return zero, false, errIssueCalendarRecord
			}
			return zero, false, err
		}
		occurrence = previous
	}
	occurrence.Generation = next.Generation
	applied, err := r.changeDue(ctx, head, next, &occurrence, calendarHeadDue)
	if err != nil || !applied {
		return zero, false, err
	}
	return occurrence.occurrence(), true, nil
}

func (r *IssueCalendar) currentOccurrence(ctx context.Context, head issueCalendarHead) (issueCalendarOccurrence, error) {
	job := head.Schedule
	id := issuestore.OccurrenceID{ScheduleID: job.ID, DueAt: job.NextRunAt}
	occurrence, found, err := r.readOccurrence(ctx, id, job.ProjectID)
	if err != nil {
		return occurrence, err
	}
	if !found || occurrence.Generation != head.Generation || occurrence.Value.Version != job.Version || occurrence.Value.Status != "claimed" {
		return occurrence, issuestore.ErrCalendarLost
	}
	if occurrence.Intent != issueCalendarIntent(job) || occurrence.Value.WorkflowID != job.WorkflowID || occurrence.Value.RunnerID != job.RunnerID {
		return occurrence, errIssueCalendarRecord
	}
	return occurrence, nil
}

func (r *IssueCalendar) currentLease(ctx context.Context, lease issuestore.CalendarLease) (issueCalendarHead, issueCalendarOccurrence, error) {
	if lease.Generation < 1 || !issueCalendarIDPattern.MatchString(lease.ID.ScheduleID) || !issueCalendarDueTime(lease.ID.DueAt) {
		return issueCalendarHead{}, issueCalendarOccurrence{}, issuestore.ErrCalendarLost
	}
	head, found, err := r.readHead(ctx, lease.ID.ScheduleID)
	if err != nil {
		return head, issueCalendarOccurrence{}, err
	}
	if !found || !head.Schedule.Enabled || head.Generation != lease.Generation || head.LeaseUntilMS <= head.now.UnixMilli() ||
		!head.Schedule.NextRunAt.Equal(lease.ID.DueAt) {
		return head, issueCalendarOccurrence{}, issuestore.ErrCalendarLost
	}
	occurrence, err := r.currentOccurrence(ctx, head)
	return head, occurrence, err
}

func (r *IssueCalendar) PrepareIssueOccurrence(ctx context.Context, lease issuestore.CalendarLease, digest string, principal int64,
	flowVersion, flowRevision int,
) (issuestore.IssueOccurrence, error) {
	var zero issuestore.IssueOccurrence
	if !validIssueDispatchDigest(digest) || principal <= 0 || principal > maxAccountID || flowVersion <= 0 || flowRevision <= 0 {
		return zero, issuestore.ErrDispatchSourceChanged
	}
	ctx, stop := context.WithTimeout(ctx, commandTimeout)
	defer stop()
	for range issueMutationAttempts {
		head, occurrence, err := r.currentLease(ctx, lease)
		if err != nil {
			return zero, err
		}
		if occurrence.SourceDigest != "" {
			if occurrence.SourceDigest != digest || occurrence.Principal != principal || occurrence.FlowVersion != flowVersion || occurrence.FlowRevision != flowRevision {
				return zero, issuestore.ErrDispatchSourceChanged
			}
			return occurrence.occurrence(), nil
		}
		occurrence.SourceDigest, occurrence.Principal = digest, principal
		occurrence.FlowVersion, occurrence.FlowRevision = flowVersion, flowRevision
		applied, err := r.writeCalendar(ctx, head, head, &occurrence, calendarLeaseLive)
		if err != nil || applied {
			return occurrence.occurrence(), err
		}
	}
	return zero, issuestore.ErrCalendarLost
}

func (r *IssueCalendar) FailIssueOccurrence(ctx context.Context, lease issuestore.CalendarLease, reason string) error {
	var status string
	switch reason {
	case "already_started", "issue_ineligible":
		status = "skipped"
	case "authority_revoked", "intent_changed", "unsupported_execution":
		status = "failed"
	default:
		return errIssueCalendarRecord
	}
	return r.finishIssueOccurrence(ctx, lease, status, reason, "", "")
}

func (r *IssueCalendar) finishIssueOccurrence(ctx context.Context, lease issuestore.CalendarLease, status, reason, taskID, runID string) error {
	ctx, stop := context.WithTimeout(ctx, commandTimeout)
	defer stop()
	for range issueMutationAttempts {
		head, occurrence, err := r.currentLease(ctx, lease)
		if err != nil {
			return err
		}
		if err := r.verifyOccurrenceOutcome(ctx, occurrence, status, reason, taskID, runID); err != nil {
			return err
		}
		next := head
		next.LeaseUntilMS = 0
		anchor := calendarAnchor(head)
		next.Schedule.NextRunAt, err = cronexpr.Next(head.Schedule.Cron, anchor)
		if err != nil {
			return err
		}
		occurrence.Value.Status, occurrence.Value.Reason, occurrence.Value.FinishedAt = status, reason, anchor
		occurrence.Value.TaskID, occurrence.Value.RunID = taskID, runID
		applied, err := r.changeDue(ctx, head, next, &occurrence, calendarLeaseLive)
		if err != nil || applied {
			return err
		}
	}
	return issuestore.ErrCalendarLost
}

func (r *IssueCalendar) ListIssueSchedules(ctx context.Context, project string) ([]issuestore.IssueSchedule, error) {
	ctx, stop := context.WithTimeout(ctx, commandTimeout)
	defer stop()
	items := make([]issuestore.IssueSchedule, 0)
	const maxIndexEntries = 4 * issueCalendarListLimit
	statement := `SELECT schedule_id,predecessor_revision,operation_id,staged_ms FROM ` + r.projects + ` WHERE project_id=? LIMIT ?`
	rows := r.query(ctx, statement, project, maxIndexEntries+1).Consistency(gocql.LocalQuorum).PageSize(issueCalendarListLimit).Iter()
	var hint issueCalendarProjectHint
	for examined := 0; len(items) < issueCalendarListLimit && rows.Scan(&hint.id, &hint.predecessor, &hint.op, &hint.staged); examined++ {
		if examined >= maxIndexEntries || !hint.valid() {
			return nil, errors.Join(errIssueCalendarRecord, rows.Close())
		}
		head, found, err := r.readHead(ctx, hint.id)
		if err != nil || !found || head.Schedule.ProjectID != project {
			return nil, errors.Join(errIssueCalendarRecord, err, rows.Close())
		}
		if head.Schedule.Version > 0 {
			if head.ProjectOp != hint.op || head.revision <= hint.predecessor {
				current, found, err := r.readCalendarProjectHint(ctx, project, hint.id)
				if err != nil || !found || head.ProjectOp != current.op || head.revision <= current.predecessor {
					return nil, errors.Join(errIssueCalendarRecord, err, rows.Close())
				}
			}
			items = append(items, head.Schedule)
		}
	}
	return items, rows.Close()
}

func (r *IssueCalendar) ListIssueOccurrences(ctx context.Context, project, id string) ([]issuestore.IssueOccurrence, error) {
	ctx, stop := context.WithTimeout(ctx, commandTimeout)
	defer stop()
	items := make([]issuestore.IssueOccurrence, 0)
	if !issueCalendarIDPattern.MatchString(id) {
		return items, nil
	}
	head, found, err := r.readHead(ctx, id)
	if err != nil || !found || head.Schedule.ProjectID != project || head.Schedule.Version == 0 {
		return items, err
	}
	statement := `SELECT due_ms,project_id,revision,operation_id,payload FROM ` + r.authority +
		` WHERE schedule_id=? AND kind=1 LIMIT ?`
	rows := r.query(ctx, statement, id, issueCalendarListLimit).Consistency(gocql.LocalSerial).Iter()
	var due, revision int64
	var scope string
	var op gocql.UUID
	var raw []byte
	for rows.Scan(&due, &scope, &revision, &op, &raw) {
		var record issueCalendarOccurrence
		if scope != project || revision <= 0 || op == (gocql.UUID{}) || len(raw) > issueCalendarRecordLimit ||
			json.Unmarshal(raw, &record) != nil || !record.valid(id, due, project) {
			return nil, errors.Join(errIssueCalendarRecord, rows.Close())
		}
		items = append(items, record.occurrence())
	}
	return items, rows.Close()
}
