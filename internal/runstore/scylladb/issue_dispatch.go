// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"strings"

	"agentflow/internal/domain"
	"agentflow/internal/issuestore"
	"agentflow/internal/runstore"

	"github.com/gocql/gocql"
)

var (
	_ issuestore.Dispatches     = (*IssueDispatches)(nil)
	_ issuestore.DispatchSource = (*IssuesRepo)(nil)
)

type IssueDispatches struct {
	issues      *IssuesRepo
	admission   *FixedAdmissionCoordinator
	tasks       *RunnerTasksRepo
	allowlisted func(string) bool
	recovery    string
	calendar    *IssueCalendar
}

func issueAuthorityForCommands(table string) string {
	return strings.TrimSuffix(table, runCommandTable) + issueContentTable
}

func NewIssueDispatches(issues *IssuesRepo, admission *FixedAdmissionCoordinator, tasks *RunnerTasksRepo,
	allowlistedAdmin func(string) bool,
) (*IssueDispatches, error) {
	if issues == nil || admission == nil || admission.runs == nil || tasks == nil || !admission.runs.issueDispatchEnabled ||
		issues.session != admission.runs.session || issues.session != tasks.session ||
		issues.authority != issueAuthorityForCommands(admission.runs.table) ||
		strings.TrimSuffix(issues.authority, issueContentTable) != strings.TrimSuffix(tasks.authority, taskAuthorityTable) {
		return nil, errors.New("ScyllaDB Issue dispatch needs current Issue, Run, admission and Runner task authority in one keyspace")
	}
	return &IssueDispatches{issues: issues, admission: admission, tasks: tasks, allowlisted: allowlistedAdmin,
		recovery: strings.TrimSuffix(issues.authority, issueContentTable) + issueDispatchRecoveryTable}, nil
}

func (r *IssueDispatches) dispatchIssue(ctx context.Context, intent issuestore.DispatchIntent) (scyllaIssueRecord, domain.Issue, error) {
	row, found, err := r.issues.issueRecord(ctx, intent.IssueID, issuePayload|issueExecution|issueDispatch)
	if err != nil {
		return row, domain.Issue{}, err
	}
	if !found {
		return row, domain.Issue{}, issuestore.ErrIssueNotFound
	}
	if row.project != intent.ProjectID {
		return row, domain.Issue{}, issuestore.ErrIssueScopeChanged
	}
	if err := row.issueWriteError(); err != nil {
		return row, domain.Issue{}, err
	}
	issue, err := row.issue()
	return row, issue, err
}

func (r *IssueDispatches) dispatchGrant(ctx context.Context, intent issuestore.DispatchIntent) (projectRecord, error) {
	return r.issues.dispatchGrant(ctx, intent, r.allowlisted)
}

func (r *IssuesRepo) dispatchGrant(ctx context.Context, intent issuestore.DispatchIntent, allowlisted func(string) bool) (projectRecord, error) {
	project, found, err := r.projects.readRecord(ctx, intent.ProjectID, false)
	if err != nil {
		return project, err
	}
	if !found || !project.archived.IsZero() {
		return project, runstore.ErrRunDispatchForbidden
	}
	account, err := r.accounts.readAccount(ctx, intent.ActorID, false)
	if err != nil {
		return project, err
	}
	admin := domain.IsPlatformAdmin(account.identity()) || allowlisted != nil && allowlisted(account.canonical)
	if account.state != accountActive || !admin && !project.membership().HasWritableMember(intent.ActorID) {
		return project, runstore.ErrRunDispatchForbidden
	}
	return project, nil
}

func (r *IssueDispatches) LookupIssueDispatch(ctx context.Context, intent issuestore.DispatchIntent) (issuestore.DispatchResult, error) {
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	if !validScyllaIssueDispatchIntent(intent) || intent.Mode == "scheduled" {
		return issuestore.DispatchResult{}, runstore.ErrRunDispatchRequired
	}
	if _, err := r.dispatchGrant(ctx, intent); err != nil {
		return issuestore.DispatchResult{}, err
	}
	if _, _, err := r.dispatchIssue(ctx, intent); err != nil {
		return issuestore.DispatchResult{}, err
	}
	return r.resolveIssueDispatch(ctx, intent)
}

func (r *IssueDispatches) CreateIssueDispatchedRun(ctx context.Context, command issuestore.DispatchCommand, proposed domain.Run) (issuestore.DispatchResult, error) {
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	intent := command.DispatchIntent
	if !validScyllaIssueDispatchIntent(intent) || !validIssueDispatchDigest(command.SourceDigest) {
		return issuestore.DispatchResult{}, runstore.ErrRunDispatchRequired
	}
	var timer *issueCalendarDispatchLink
	if intent.Mode == "scheduled" {
		link, err := r.checkCalendarSubmission(ctx, command, proposed)
		if err != nil {
			return issuestore.DispatchResult{}, err
		}
		timer = &link
	} else if command.Calendar != nil || command.ScheduleJobID != "" || command.TriggerOrigin != "" && command.TriggerOrigin != "manual" {
		return issuestore.DispatchResult{}, runstore.ErrRunDispatchRequired
	}
	for range issueMutationAttempts {
		if timer != nil {
			result, err := r.ReplayIssueOccurrence(ctx, *command.Calendar)
			if !errors.Is(err, runstore.ErrRunDispatchNotFound) {
				return result, err
			}
		}
		project, err := r.dispatchGrant(ctx, intent)
		if err != nil {
			return issuestore.DispatchResult{}, err
		}
		if timer == nil {
			if existing, err := r.resolveIssueDispatch(ctx, intent); !errors.Is(err, runstore.ErrRunDispatchNotFound) {
				return existing, err
			}
		}
		row, issue, err := r.dispatchIssue(ctx, intent)
		if err != nil {
			return issuestore.DispatchResult{}, err
		}
		if row.dispatchKey != "" {
			if row.dispatchKey == intent.Key {
				continue
			}
			return issuestore.DispatchResult{}, issuestore.ErrDispatchAlreadyStarted
		}
		if timer != nil {
			if row.executionLinks != 0 || issue.LatestTaskID != "" {
				return issuestore.DispatchResult{}, issuestore.ErrDispatchAlreadyStarted
			}
			if !issuestore.EligibleCalendarIssue(issue) {
				return issuestore.DispatchResult{}, issuestore.ErrDispatchBlocked
			}
		}
		if issue.ExecutionBlockedReason() != "" || issue.Clarification.Status == "analyzing" {
			return issuestore.DispatchResult{}, issuestore.ErrDispatchBlocked
		}
		if issueDispatchDigest(row.payload) != command.SourceDigest || proposed.ExecutionContext.IssueNumber != issue.Number {
			return issuestore.DispatchResult{}, issuestore.ErrDispatchSourceChanged
		}
		if proposed.ExecutionContext.ResponsibleUserID != issuestore.DispatchPrincipal(issue, proposed.WorkflowID, project.ownerID) {
			return issuestore.DispatchResult{}, issuestore.ErrDispatchPrincipal
		}
		imports, err := r.issues.readImportedIssueHistory(ctx, issue.ID, issue.ProjectID)
		if err != nil {
			return issuestore.DispatchResult{}, err
		}
		if timer != nil && len(imports.started) != 0 {
			return issuestore.DispatchResult{}, issuestore.ErrDispatchAlreadyStarted
		}
		if err := r.verifyWorkflowLane(ctx, intent, proposed.WorkflowID, imports); err != nil {
			return issuestore.DispatchResult{}, err
		}
		draft, err := prepareScyllaIssueDispatchRun(intent, proposed)
		if err != nil {
			return issuestore.DispatchResult{}, err
		}
		prior, err := imports.predecessor(intent, draft.WorkflowID)
		if err != nil {
			return issuestore.DispatchResult{}, err
		}
		if prior.ID != "" {
			draft.ExecutionContext.TaskID = prior.ID
		}
		if _, err := r.admission.targetLimit(ctx, draft); err != nil {
			return issuestore.DispatchResult{}, err
		}
		after, err := r.dispatchGrant(ctx, intent)
		if err != nil {
			return issuestore.DispatchResult{}, err
		}
		if after.version != project.version || after.rosterVersion != project.rosterVersion {
			continue
		}
		encoded, err := encodeRunGraph(draft)
		if err != nil {
			return issuestore.DispatchResult{}, err
		}
		binding, err := r.issues.freezeIssueDispatchBinding(ctx, issue, draft.WorkflowID)
		if err != nil {
			return issuestore.DispatchResult{}, err
		}
		receipt := scyllaIssueDispatchReceipt{Intent: intent, HeadRevision: row.revision, SourceDigest: command.SourceDigest, State: issueDispatchReserved,
			Task: issueDispatchTask(issue, intent, draft, row.now), Draft: encoded, Binding: binding, Calendar: timer}
		if prior.ID != "" {
			receipt.ImportedGeneration = &prior.DispatchGeneration
			receipt.Task.CreatedAt = prior.CreatedAt
			receipt.Task.DispatchGeneration = prior.DispatchGeneration + 1
			receipt.Task.DispatchReservedAt = &row.now
		}
		if timer != nil {
			receipt.Task.TriggerOrigin, receipt.Task.ScheduleJobID = "timer", timer.ID.ScheduleID
			if _, _, err := r.calendar.currentLease(ctx, *command.Calendar); err != nil {
				return issuestore.DispatchResult{}, err
			}
		}
		if err := r.stageIssueDispatchRecovery(ctx, receipt); err != nil {
			return issuestore.DispatchResult{}, err
		}
		if err := r.issues.stageNativeMRDispatch(ctx, receipt); err != nil {
			return issuestore.DispatchResult{}, err
		}
		created, err := r.issues.beginIssueDispatch(ctx, row, receipt)
		if err != nil {
			return issuestore.DispatchResult{}, err
		}
		if created {
			var result issuestore.DispatchResult
			if timer != nil {
				result, err = r.ReplayIssueOccurrence(ctx, *command.Calendar)
			} else {
				result, err = r.resolveIssueDispatch(ctx, intent)
			}
			result.Created = err == nil
			return result, err
		}
	}
	return issuestore.DispatchResult{}, issuestore.ErrIssueEditStale
}

func prepareScyllaIssueDispatchRun(intent issuestore.DispatchIntent, run domain.Run) (domain.Run, error) {
	if run.WorkflowSnapshot.Status != "published" || run.WorkflowSnapshot.Generic || run.WorkflowSnapshot.AutoSelectSandbox ||
		!run.WorkflowSnapshot.Shared && run.WorkflowSnapshot.ProjectID != intent.ProjectID ||
		run.Status != "queued" || run.ExecutionContext.IssueID != intent.IssueID || run.ExecutionContext.TaskID != intent.TaskID(run.WorkflowID) || run.IssueDispatchGeneration != 0 ||
		run.ExecutionContext.ScheduleJobID != "" || run.ExecutionContext.SharedScheduleID != "" {
		return domain.Run{}, runstore.ErrRunDispatchRequired
	}
	id, err := runIDForCommand(intent.ProjectID, intent.RunDispatchKey())
	if err != nil {
		return domain.Run{}, err
	}
	run, err = initialRun(id, intent.ProjectID, run)
	if err != nil {
		return domain.Run{}, err
	}
	return run, ValidateFixedNativeWorkflow(run)
}

func (r *IssueDispatches) verifyWorkflowLane(ctx context.Context, intent issuestore.DispatchIntent, workflowID string, imports scyllaImportedIssueHistory) error {
	lane, found, err := r.issues.readIssueDispatchLane(ctx, intent.IssueID, workflowID)
	if err != nil {
		return err
	}
	if found && lane.ProjectID != intent.ProjectID {
		return errIssueContentInvalid
	}
	found = found || imports.started[workflowID]
	if intent.Mode == "rerun" && !found {
		return issuestore.ErrDispatchRerunMissing
	}
	if (intent.Mode == "primary" || intent.Mode == "scheduled") && found {
		return issuestore.ErrDispatchAlreadyStarted
	}
	return nil
}

func (r *IssueDispatches) resolveIssueDispatch(ctx context.Context, intent issuestore.DispatchIntent) (issuestore.DispatchResult, error) {
	receipt, found, err := r.issues.readIssueDispatch(ctx, intent.IssueID, intent.Key)
	if err != nil {
		return issuestore.DispatchResult{}, err
	}
	if !found {
		return issuestore.DispatchResult{}, runstore.ErrRunDispatchNotFound
	}
	if receipt.Intent != intent {
		return issuestore.DispatchResult{}, runstore.ErrRunDispatchConflict
	}
	result, err := r.resumeIssueDispatch(ctx, intent, nil)
	if errors.Is(err, runstore.ErrRunDispatchNotFound) {
		// A committed reservation is never reported as a fresh key. Retries
		// must continue from the original frozen Issue command.
		err = errors.Join(ErrIssueContentCommitUnknown, errIssueDispatchProjectionPending)
	}
	return result, err
}

func (r *IssueDispatches) resumeIssueDispatch(ctx context.Context, intent issuestore.DispatchIntent, lease *issuestore.CalendarLease) (issuestore.DispatchResult, error) {
	for range issueMutationAttempts {
		receipt, found, err := r.issues.readIssueDispatch(ctx, intent.IssueID, intent.Key)
		if err != nil {
			return issuestore.DispatchResult{}, err
		}
		if !found || receipt.Intent != intent {
			return issuestore.DispatchResult{}, errIssueContentInvalid
		}
		if receipt.Calendar != nil {
			switch receipt.State {
			case issueDispatchPublished:
				return r.publishedIssueDispatch(ctx, receipt, true)
			case issueDispatchDenied:
				return issuestore.DispatchResult{}, r.issues.deniedIssueDispatch(ctx, receipt)
			}
		}
		row, issue, err := r.dispatchIssue(ctx, intent)
		if err != nil {
			return issuestore.DispatchResult{}, err
		}
		switch receipt.State {
		case issueDispatchDenied:
			return issuestore.DispatchResult{}, r.issues.deniedIssueDispatch(ctx, receipt)
		case issueDispatchReserved:
			if row.dispatchKey != intent.Key {
				continue
			}
			var denial string
			if receipt.Calendar != nil {
				denial, err = r.checkScheduledIssueReservation(ctx, row, issue, receipt, lease)
			} else {
				denial, err = r.checkReservedIssueDispatch(ctx, row, issue, receipt)
			}
			if err != nil {
				return issuestore.DispatchResult{}, err
			}
			if _, err := r.issues.decideIssueDispatch(ctx, row, receipt, denial); err != nil {
				return issuestore.DispatchResult{}, err
			}
		case issueDispatchArmed:
			if row.dispatchKey != intent.Key {
				continue
			}
			run, err := r.admission.runs.allocateIssueDispatch(ctx, r.issues, receipt)
			if err != nil {
				return issuestore.DispatchResult{}, err
			}
			if _, err := r.issues.publishIssueDispatch(ctx, row, issue, receipt, run); err != nil {
				return issuestore.DispatchResult{}, err
			}
		case issueDispatchPublished:
			return r.publishedIssueDispatch(ctx, receipt, false)
		}
	}
	return issuestore.DispatchResult{}, ErrIssueContentCommitUnknown
}

func (r *IssueDispatches) publishedIssueDispatch(ctx context.Context, receipt scyllaIssueDispatchReceipt, retainDeleted bool) (issuestore.DispatchResult, error) {
	if err := r.admission.runs.requireIssueCalendarAuthorization(ctx, receipt); err != nil {
		return issuestore.DispatchResult{}, err
	}
	link := receipt.link()
	canonical, err := r.admission.runs.readDispatchCommand(ctx, link.ProjectID, link.DispatchKey)
	if err != nil {
		return issuestore.DispatchResult{}, err
	}
	if canonical.fixedAdmission == nil || issueExecutionLinkFor(canonical) != link || !receipt.matchesRun(canonical.run) {
		return issuestore.DispatchResult{}, errIssueContentInvalid
	}
	if receipt.WorkflowFence != nil {
		if err := r.issues.confirmIssueDispatchWorkflowPublication(ctx, receipt, canonical); err != nil {
			return issuestore.DispatchResult{}, err
		}
		if err := r.issues.settleIssueDispatchWorkflow(ctx, receipt); err != nil {
			return issuestore.DispatchResult{}, err
		}
	}
	if retainDeleted && canonical.state == commandDeleted && canonical.fixedAdmission.Settled != nil {
		return issuestore.DispatchResult{Task: receipt.Task, Run: canonical.run}, nil
	}
	run, err := r.admission.ReplayFixedDispatch(ctx, runstore.Dispatch{ProjectID: link.ProjectID, DispatchKey: link.DispatchKey, Fingerprint: link.Fingerprint})
	if err != nil {
		return issuestore.DispatchResult{}, err
	}
	if !receipt.matchesRun(run) {
		return issuestore.DispatchResult{}, errIssueContentInvalid
	}
	return issuestore.DispatchResult{Task: receipt.Task, Run: run}, nil
}

func (r *IssueDispatches) checkReservedIssueDispatch(ctx context.Context, row scyllaIssueRecord, issue domain.Issue, receipt scyllaIssueDispatchReceipt) (string, error) {
	project, err := r.dispatchGrant(ctx, receipt.Intent)
	if errors.Is(err, runstore.ErrRunDispatchForbidden) {
		return "actor", nil
	}
	if err != nil {
		return "", err
	}
	if issue.ExecutionBlockedReason() != "" || issue.Clarification.Status == "analyzing" {
		return "blocked", nil
	}
	if issueDispatchDigest(row.payload) != receipt.SourceDigest {
		return "source", nil
	}
	run, err := receipt.draftRun()
	if err != nil {
		return "", err
	}
	if run.ExecutionContext.ResponsibleUserID != issuestore.DispatchPrincipal(issue, run.WorkflowID, project.ownerID) {
		return "principal", nil
	}
	_, err = r.admission.targetLimit(ctx, run)
	if errors.Is(err, runstore.ErrRunTargetDenied) {
		return "runner", nil
	}
	if err != nil && !errors.Is(err, runstore.ErrRunTargetUnavailable) {
		return "", err
	}
	after, err := r.dispatchGrant(ctx, receipt.Intent)
	if errors.Is(err, runstore.ErrRunDispatchForbidden) {
		return "actor", nil
	}
	if err != nil {
		return "", err
	}
	if project.version != after.version || project.rosterVersion != after.rosterVersion {
		return "", issuestore.ErrIssueEditStale
	}
	return "", nil
}

func (r *IssueDispatches) IssueDispatchRuns(ctx context.Context, issueID, projectID string) ([]domain.Run, error) {
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	intent := issuestore.DispatchIntent{IssueID: issueID, ProjectID: projectID}
	if _, _, err := r.dispatchIssue(ctx, intent); err != nil {
		return nil, err
	}
	query := "SELECT entry_id,payload FROM " + r.issues.authority + " WHERE issue_id=? AND kind=?"
	rows := r.issues.query(ctx, query, issueID, issueExecutionHistoryKind).Consistency(gocql.LocalQuorum).PageSize(64).Iter()
	runs := make([]domain.Run, 0)
	seenRuns := make(map[string]bool)
	var id string
	var payload []byte
	for rows.Scan(&id, &payload) {
		link, err := decodeIssueExecutionLink(issueID, payload)
		if err != nil || link.ProjectID != projectID || link.RunID != id {
			return nil, errors.Join(errIssueContentInvalid, err, rows.Close())
		}
		if issueRunKeyPattern.MatchString(link.DispatchKey) {
			proof, published, err := r.issues.readIssueExecutionLink(ctx, issueID, issueDispatchPublicationKind, id)
			if err != nil || published && proof != link {
				return nil, errors.Join(errIssueContentInvalid, err, rows.Close())
			}
			if !published {
				continue
			}
		}
		address, err := commandAddress(id)
		if err != nil {
			return nil, errors.Join(err, rows.Close())
		}
		stored, err := r.admission.runs.readCommandHeader(ctx, address)
		if err != nil {
			return nil, errors.Join(err, rows.Close())
		}
		if stored.state == commandDeleted {
			continue
		}
		if stored.state != commandActive || issueExecutionLinkFor(stored) != link {
			return nil, errors.Join(errIssueContentInvalid, rows.Close())
		}
		runs = append(runs, stored.run)
		seenRuns[stored.run.ID] = true
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	imports, err := r.issues.readImportedIssueHistory(ctx, issueID, projectID)
	if err != nil {
		return nil, err
	}
	for _, item := range imports.tasks {
		if item.attempt.State != "started" || seenRuns[item.task.RunID] {
			continue
		}
		run, err := r.admission.runs.readRunHeader(ctx, item.task.RunID)
		if err != nil {
			return nil, err
		}
		if !matchesImportedIssueRun(item, run) {
			return nil, errIssueContentInvalid
		}
		runs = append(runs, run)
		seenRuns[run.ID] = true
	}
	if _, _, err := r.dispatchIssue(ctx, intent); err != nil {
		return nil, err
	}
	slices.SortFunc(runs, func(a, b domain.Run) int {
		if order := b.CreatedAt.Compare(a.CreatedAt); order != 0 {
			return order
		}
		return cmp.Compare(b.ID, a.ID)
	})
	return runs, nil
}

func matchesImportedIssueRun(item scyllaImportedIssueTask, run domain.Run) bool {
	target := run.ExecutionContext
	return run.ID == item.task.RunID && run.WorkflowID == item.task.WorkflowID && domain.TerminalRunStatus(run.Status) &&
		target.IssueID == item.task.IssueID && target.ProjectID == item.attempt.ProjectID && target.TaskID == item.task.ID &&
		target.ParentRunID == "" && !run.IsWorkspace()
}
