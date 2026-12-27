// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"
	"strings"

	"agentflow/internal/domain"
	"agentflow/internal/issuestore"
	"agentflow/internal/runstore"
)

func (r *RunsRepo) requireIssueCalendarAuthorization(ctx context.Context, receipt scyllaIssueDispatchReceipt) error {
	if receipt.Calendar == nil {
		return nil
	}
	calendar := IssueCalendar{session: r.session, authority: strings.TrimSuffix(r.table, runCommandTable) + issueCalendarAuthorityTable}
	occurrence, found, err := calendar.readOccurrence(ctx, receipt.Calendar.ID, receipt.Intent.ProjectID)
	if err != nil {
		return err
	}
	if !found || occurrence.AuthorizedRevision != receipt.HeadRevision || !occurrence.matchesReceipt(receipt) ||
		occurrence.Value.Status != "claimed" && occurrence.Value.Status != "succeeded" {
		return errIssueCalendarRecord
	}
	return nil
}

// The receipt always names the scheduled instant and frozen configuration.
// The Worker lease generation only fences authorization and completion.
type issueCalendarDispatchLink struct {
	ID      issuestore.OccurrenceID `json:"id"`
	Version int64                   `json:"version"`
}

func (link issueCalendarDispatchLink) valid(intent issuestore.DispatchIntent) bool {
	return link.Version > 0 && issueCalendarIDPattern.MatchString(link.ID.ScheduleID) && issueCalendarDueTime(link.ID.DueAt) &&
		intent.Key == issueCalendarIntentKey(intent.ProjectID, link.ID.ScheduleID, link.ID.DueAt.UnixMilli())
}

func (occurrence issueCalendarOccurrence) matchesReceipt(receipt scyllaIssueDispatchReceipt) bool {
	return receipt.Calendar != nil && receipt.Calendar.ID.ScheduleID == occurrence.Value.ID.ScheduleID &&
		receipt.Calendar.ID.DueAt.Equal(occurrence.Value.ID.DueAt) && receipt.Calendar.Version == occurrence.Value.Version &&
		receipt.Intent == occurrence.Intent && receipt.SourceDigest == occurrence.SourceDigest &&
		receipt.Task.IssueID == occurrence.Intent.IssueID && receipt.Task.WorkflowID == occurrence.Value.WorkflowID &&
		(occurrence.AuthorizedRevision == 0 || occurrence.AuthorizedRevision == receipt.HeadRevision)
}

func (occurrence issueCalendarOccurrence) matchesDraft(draft domain.Run) bool {
	return occurrence.Value.WorkflowID == draft.WorkflowID && occurrence.Value.RunnerID == draft.ExecutionContext.ExecutionRunnerID &&
		occurrence.Principal == draft.ExecutionContext.ResponsibleUserID && occurrence.FlowVersion == draft.WorkflowSnapshot.Version &&
		occurrence.FlowRevision == draft.WorkflowSnapshot.Revision && draft.WorkflowSnapshot.ProjectID == occurrence.Value.ProjectID
}

func (r *IssueCalendar) occurrenceForLease(ctx context.Context, lease issuestore.CalendarLease) (issueCalendarOccurrence, error) {
	if lease.Generation < 1 || !issueCalendarIDPattern.MatchString(lease.ID.ScheduleID) || !issueCalendarDueTime(lease.ID.DueAt) {
		return issueCalendarOccurrence{}, issuestore.ErrCalendarLost
	}
	head, found, err := r.readHead(ctx, lease.ID.ScheduleID)
	if err != nil {
		return issueCalendarOccurrence{}, err
	}
	if !found || head.Schedule.Version == 0 {
		return issueCalendarOccurrence{}, issuestore.ErrCalendarLost
	}
	occurrence, found, err := r.readOccurrence(ctx, lease.ID, head.Schedule.ProjectID)
	if err != nil {
		return occurrence, err
	}
	if !found || occurrence.Generation != lease.Generation {
		return occurrence, issuestore.ErrCalendarLost
	}
	if occurrence.Value.Status == "succeeded" {
		return occurrence, nil
	}
	if occurrence.Value.Status != "claimed" || !head.Schedule.Enabled || head.Generation != lease.Generation ||
		head.LeaseUntilMS <= head.now.UnixMilli() || !head.Schedule.NextRunAt.Equal(lease.ID.DueAt) ||
		occurrence.Value.Version != head.Schedule.Version || occurrence.Intent != issueCalendarIntent(head.Schedule) {
		return occurrence, issuestore.ErrCalendarLost
	}
	return occurrence, nil
}

func (r *IssueDispatches) checkCalendarSubmission(ctx context.Context, command issuestore.DispatchCommand, draft domain.Run) (issueCalendarDispatchLink, error) {
	var zero issueCalendarDispatchLink
	if r.calendar == nil || command.Calendar == nil || command.ScheduleJobID != command.Calendar.ID.ScheduleID || command.TriggerOrigin != "timer" {
		return zero, runstore.ErrRunDispatchRequired
	}
	occ, err := r.calendar.occurrenceForLease(ctx, *command.Calendar)
	if err != nil {
		return zero, err
	}
	if occ.Intent != command.DispatchIntent || occ.SourceDigest != command.SourceDigest || !occ.matchesDraft(draft) {
		return zero, runstore.ErrRunDispatchConflict
	}
	return issueCalendarDispatchLink{ID: occ.Value.ID, Version: occ.Value.Version}, nil
}

// ReplayIssueOccurrence resolves the original Issue receipt before a caller
// considers current Issue eligibility or prepares another draft.
func (r *IssueDispatches) ReplayIssueOccurrence(ctx context.Context, lease issuestore.CalendarLease) (issuestore.DispatchResult, error) {
	var zero issuestore.DispatchResult
	if r.calendar == nil {
		return zero, runstore.ErrRunDispatchRequired
	}
	ctx, stop := context.WithTimeout(ctx, commandTimeout)
	defer stop()
	occ, err := r.calendar.occurrenceForLease(ctx, lease)
	if err != nil {
		return zero, err
	}
	receipt, found, err := r.issues.readIssueDispatch(ctx, occ.Intent.IssueID, occ.Intent.Key)
	if err != nil {
		return zero, err
	}
	if !found {
		if occ.AuthorizedRevision != 0 {
			return zero, errIssueCalendarRecord
		}
		return zero, runstore.ErrRunDispatchNotFound
	}
	if !occ.matchesReceipt(receipt) {
		return zero, runstore.ErrRunDispatchConflict
	}
	if occ.Value.Status == "succeeded" && (receipt.State != issueDispatchPublished || receipt.Task.ID != occ.Value.TaskID ||
		receipt.Task.RunID != occ.Value.RunID) {
		return zero, errIssueCalendarRecord
	}
	var result issuestore.DispatchResult
	if receipt.State == issueDispatchPublished {
		result, err = r.publishedIssueDispatch(ctx, receipt, true)
	} else {
		result, err = r.resumeIssueDispatch(ctx, occ.Intent, &lease)
	}
	if err != nil {
		if errors.Is(err, runstore.ErrRunDispatchNotFound) {
			err = errors.Join(ErrIssueCalendarPublicationPending, errIssueDispatchProjectionPending)
		}
		return zero, err
	}
	if !occ.matchesDraft(result.Run) {
		return zero, errIssueCalendarRecord
	}
	if occ.Value.Status == "succeeded" {
		return result, nil
	}
	if err := r.calendar.finishIssueOccurrence(ctx, lease, "succeeded", "", result.Task.ID, result.Run.ID); err != nil {
		return zero, err
	}
	return result, nil
}

func (r *IssueDispatches) checkScheduledIssueReservation(ctx context.Context, row scyllaIssueRecord, issue domain.Issue,
	receipt scyllaIssueDispatchReceipt, lease *issuestore.CalendarLease,
) (string, error) {
	if r.calendar == nil {
		return "", errIssueCalendarRecord
	}
	occ, found, err := r.calendar.readOccurrence(ctx, receipt.Calendar.ID, receipt.Intent.ProjectID)
	if err != nil {
		return "", err
	}
	if !found || !occ.matchesReceipt(receipt) || occ.Value.Status == "succeeded" {
		return "", errIssueCalendarRecord
	}
	if occ.Value.Status != "claimed" {
		return "calendar", nil
	}
	if occ.AuthorizedRevision == 0 && lease == nil {
		// Background Issue recovery must wait for a claimed calendar lease
		// before authorizing. It may finish an already authorized receipt.
		return "", ErrIssueCalendarPublicationPending
	}
	if row.executionLinks != 1 || issue.LatestTaskID != "" {
		return "started", nil
	}
	if !issuestore.EligibleCalendarIssue(issue) {
		return "blocked", nil
	}
	draft, err := receipt.draftRun()
	if err != nil || !occ.matchesDraft(draft) {
		return "", errors.Join(errIssueCalendarRecord, err)
	}
	heads, err := r.calendar.workflows.heads(ctx, occ.Value.WorkflowID)
	if err != nil {
		return "", err
	}
	workflow := heads.effective()
	if !workflow.live() || workflow.generic || workflow.project != receipt.Intent.ProjectID {
		return "blocked", nil
	}
	definition, err := workflow.definition()
	if err != nil {
		return "", err
	}
	if definition.Status != "published" || definition.Version != occ.FlowVersion || definition.Revision != occ.FlowRevision {
		return "source", nil
	}
	denial, err := r.checkReservedIssueDispatch(ctx, row, issue, receipt)
	if err != nil || denial != "" || occ.AuthorizedRevision != 0 {
		return denial, err
	}
	return "", r.calendar.authorizeIssueReservation(ctx, *lease, receipt)
}

func (r *IssueCalendar) authorizeIssueReservation(ctx context.Context, lease issuestore.CalendarLease, receipt scyllaIssueDispatchReceipt) error {
	for range issueMutationAttempts {
		head, occurrence, err := r.currentLease(ctx, lease)
		if err != nil {
			return err
		}
		if !occurrence.matchesReceipt(receipt) {
			return runstore.ErrRunDispatchConflict
		}
		if occurrence.AuthorizedRevision == receipt.HeadRevision {
			return nil
		}
		occurrence.AuthorizedRevision = receipt.HeadRevision
		applied, err := r.writeCalendar(ctx, head, head, &occurrence, calendarLeaseLive)
		if err != nil || applied {
			return err
		}
	}
	return issuestore.ErrCalendarLost
}

func (r *IssueCalendar) verifyOccurrenceOutcome(ctx context.Context, occurrence issueCalendarOccurrence, status, reason, taskID, runID string) error {
	if occurrence.AuthorizedRevision == 0 {
		if status == "succeeded" {
			return errIssueCalendarRecord
		}
		return nil
	}
	receipt, found, err := r.issues.readIssueDispatch(ctx, occurrence.Intent.IssueID, occurrence.Intent.Key)
	if err != nil {
		return err
	}
	if !found || !occurrence.matchesReceipt(receipt) {
		return errIssueCalendarRecord
	}
	if status == "succeeded" && receipt.State == issueDispatchPublished && receipt.Task.ID == taskID && receipt.Task.RunID == runID {
		return nil
	}
	if receipt.State == issueDispatchDenied {
		expected := map[string]string{"started": "already_started", "blocked": "issue_ineligible", "scope": "issue_ineligible",
			"workflow": "issue_ineligible", "actor": "authority_revoked", "runner": "authority_revoked",
			"source": "intent_changed", "principal": "intent_changed"}[receipt.Denial]
		if reason != "" && expected == reason {
			return nil
		}
	}
	return ErrIssueCalendarPublicationPending
}
