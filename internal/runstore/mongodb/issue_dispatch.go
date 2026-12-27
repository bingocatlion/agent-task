// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/issuestore"
	"agentflow/internal/runstore"
	"agentflow/internal/schedulestore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const issueDispatchReceipts = "execution_issue_dispatches"

var (
	ErrIssueDispatchAlreadyStarted = issuestore.ErrDispatchAlreadyStarted
	ErrIssueDispatchRerunMissing   = issuestore.ErrDispatchRerunMissing
	ErrIssueDispatchBlocked        = issuestore.ErrDispatchBlocked
	ErrIssueDispatchSourceChanged  = issuestore.ErrDispatchSourceChanged
)

type IssueDispatchIntent = issuestore.DispatchIntent
type IssueDispatchCommand = issuestore.DispatchCommand
type IssueDispatchResult = issuestore.DispatchResult

var _ issuestore.Dispatches = (*FixedTargetLifecycle)(nil)
var _ issuestore.DispatchSource = (*IssuesRepo)(nil)

type issueDispatchID struct {
	IssueID string `bson:"issue_id"`
	Key     string `bson:"key"`
}

type issueDispatchReceipt struct {
	ID            issueDispatchID         `bson:"_id"`
	ProjectID     string                  `bson:"project_id"`
	Fingerprint   string                  `bson:"fingerprint"`
	ActorID       int64                   `bson:"actor_id"`
	WorkflowID    string                  `bson:"workflow_id"`
	Lane          string                  `bson:"lane"`
	IssueSequence int64                   `bson:"issue_sequence,omitempty"`
	TaskID        string                  `bson:"task_id"`
	RunID         string                  `bson:"run_id"`
	AppliedAt     time.Time               `bson:"applied_at"`
	Task          domain.Task             `bson:"task"`
	Progress      *issueTaskProgress      `bson:"progress,omitempty"`
	ImportedFrom  *issueDispatchAttemptID `bson:"imported_from,omitempty"`
	Bindings      []deliveryBinding       `bson:"delivery_bindings,omitempty"`
}

func issueDispatchIdentity(intent IssueDispatchIntent) issueDispatchID {
	return issueDispatchID{IssueID: intent.IssueID, Key: intent.Key}
}

func validIssueDispatchIntent(intent IssueDispatchIntent) bool {
	_, digest := validSHA256Digest(intent.Fingerprint)
	return intent.IssueID != "" && intent.ProjectID != "" && intent.ActorID > 0 && intent.Key != "" &&
		len(intent.Key) <= 128 && strings.TrimSpace(intent.Key) == intent.Key && digest &&
		(intent.Mode == "primary" || intent.Mode == "rerun" || intent.Mode == "scheduled")
}

func issueRunDispatch(intent IssueDispatchIntent) runstore.Dispatch {
	return runstore.Dispatch{ProjectID: intent.ProjectID, DispatchKey: intent.RunDispatchKey(), Fingerprint: intent.Fingerprint}
}

// IssueDispatchSource returns a snapshot and digest for preparing run input.
// The digest is checked against the locked issue, not an authorization token.
func (r *IssuesRepo) IssueDispatchSource(ctx context.Context, issueID, projectID string) (domain.Issue, string, error) {
	issue, version, err := r.IssueForEdit(ctx, issueID)
	if err == nil && issue.ProjectID != projectID {
		return domain.Issue{}, "", issuestore.ErrIssueScopeChanged
	}
	return issue, version, err
}

// LookupIssueDispatch reconciles the original command without loading mutable
// defaults or requiring the original Runner to still be available.
func (r *FixedTargetLifecycle) LookupIssueDispatch(ctx context.Context, intent IssueDispatchIntent) (IssueDispatchResult, error) {
	if !validIssueDispatchIntent(intent) {
		return IssueDispatchResult{}, errors.New("invalid issue dispatch intent")
	}
	return transaction(ctx, r.db.Client(), func(ctx context.Context) (IssueDispatchResult, error) {
		issues := IssuesRepo{db: r.db}
		if _, err := issues.lockIssueDispatchSource(ctx, intent); err != nil {
			return IssueDispatchResult{}, err
		}
		if _, err := r.lockDispatchProject(ctx, intent.ProjectID, intent.ActorID); err != nil {
			return IssueDispatchResult{}, err
		}
		receipt, err := r.issueDispatchReceipt(ctx, intent)
		if errors.Is(err, mongo.ErrNoDocuments) {
			return IssueDispatchResult{}, runstore.ErrRunDispatchNotFound
		}
		if err != nil {
			return IssueDispatchResult{}, err
		}
		return r.resolveIssueDispatch(ctx, intent, receipt)
	})
}

// CreateIssueDispatchedRun commits the issue, task, run and dispatch receipt
// together for an explicitly pinned Runner. There is no separately committed
// task reservation. The draft comes from the normal engine preparation path.
func (r *FixedTargetLifecycle) CreateIssueDispatchedRun(ctx context.Context, command IssueDispatchCommand, run domain.Run) (IssueDispatchResult, error) {
	if !validIssueDispatchIntent(command.DispatchIntent) {
		return IssueDispatchResult{}, errors.New("invalid issue dispatch intent")
	}
	scheduled := command.Calendar != nil || command.ProjectSchedule != nil
	if (command.Mode == "scheduled") != scheduled || command.Calendar != nil && command.ProjectSchedule != nil {
		return IssueDispatchResult{}, runstore.ErrRunDispatchRequired
	}
	intent := command.DispatchIntent
	dispatch := issueRunDispatch(intent)
	projectSchedules := ProjectSchedulesRepo{db: r.db}
	return dispatchTransaction(ctx, r.db.Client(), func(ctx context.Context) (IssueDispatchResult, error) {
		var zero IssueDispatchResult
		issues := IssuesRepo{db: r.db}
		doc, err := issues.lockIssueDispatchSource(ctx, intent)
		if err != nil {
			return zero, err
		}
		var calendar issueScheduleDoc
		var projectSchedule projectScheduleDoc
		var projectOccurrence schedulestore.ProjectOccurrence
		receipt, err := r.issueDispatchReceipt(ctx, intent)
		if err == nil {
			if _, err := r.lockDispatchProject(ctx, intent.ProjectID, intent.ActorID); err != nil {
				return zero, err
			}
			if command.Calendar != nil {
				if err := r.verifyCalendarReplay(ctx, command, receipt); err != nil {
					return zero, err
				}
			}
			if command.ProjectSchedule != nil {
				if err := projectSchedules.verifyProjectScheduleReplay(ctx, command, receipt); err != nil {
					return zero, err
				}
			}
			return r.resolveIssueDispatch(ctx, intent, receipt)
		}
		if !errors.Is(err, mongo.ErrNoDocuments) {
			return zero, err
		}

		target := run.ExecutionContext
		if command.SourceDigest == "" || run.ID == "" || isNestedRunID(run.ID) || run.WorkflowID == "" ||
			target.IssueID != intent.IssueID || target.TaskID != intent.TaskID(run.WorkflowID) || run.IssueDispatchGeneration != 0 ||
			target.ScheduleJobID != "" || target.SharedScheduleID != "" || run.WorkflowSnapshot.ID != run.WorkflowID ||
			!target.ExecutionPinned || target.ExecutionMode != domain.ExecutionModeRunner ||
			target.ExecutionRunnerID == "" || strings.TrimSpace(target.ExecutionRunnerID) != target.ExecutionRunnerID ||
			(intent.Mode == "scheduled") != (command.ScheduleJobID != "") {
			return zero, runstore.ErrRunDispatchRequired
		}
		if err := checkInitialRun(run, dispatch); err != nil {
			return zero, err
		}
		if command.Calendar != nil {
			calendar, err = r.calendarDispatchInTransaction(ctx, command, run)
			if err != nil {
				return zero, err
			}
			if err := r.lockCalendarWorkflow(ctx, calendar.ProjectID, calendar.WorkflowID, run); err != nil {
				return zero, err
			}
		}
		if command.ProjectSchedule != nil {
			projectSchedule, projectOccurrence, err = projectSchedules.projectScheduleDispatchInTransaction(ctx, command, run)
			if err != nil {
				return zero, err
			}
		}
		bucket := r.settings.bucket(target.ExecutionRunnerID)
		if err := r.lockAdmissionBucket(ctx, bucket); err != nil {
			return zero, err
		}
		project, err := r.lockDispatchProject(ctx, intent.ProjectID, intent.ActorID)
		if err != nil {
			return zero, err
		}
		if digestBytes(doc.Payload) != command.SourceDigest {
			return zero, ErrIssueDispatchSourceChanged
		}
		issue, err := doc.issue()
		if err != nil {
			return zero, err
		}
		if target.IssueNumber != issue.Number {
			return zero, ErrIssueDispatchSourceChanged
		}
		if target.ResponsibleUserID != issuestore.DispatchPrincipal(issue, run.WorkflowID, project.OwnerID) {
			return zero, issuestore.ErrDispatchPrincipal
		}
		if reason := issue.ExecutionBlockedReason(); reason != "" {
			return zero, fmt.Errorf("%w: %s", ErrIssueDispatchBlocked, reason)
		}
		if scheduled && !issuestore.EligibleCalendarIssue(issue) {
			return zero, ErrIssueDispatchBlocked
		}
		if command.ProjectSchedule != nil {
			if issue.LatestTaskID != "" {
				return zero, issuestore.ErrDispatchAlreadyStarted
			}
			if err := projectSchedules.checkProjectScheduleRepositories(ctx, issue, run, dispatch.DispatchKey); err != nil {
				return zero, err
			}
		}
		if err := r.checkIssueDispatchLane(ctx, intent, run.WorkflowID); err != nil {
			return zero, err
		}
		// Driver retries reuse the caller's draft. Apply any historical Task
		// identity to a transaction-local copy after checking the original ID.
		prepared := run
		imported, err := r.issueDispatchPredecessor(ctx, intent, run.WorkflowID)
		if err != nil {
			return zero, err
		}
		if imported.ID != "" {
			prepared.ExecutionContext.TaskID = imported.ID
		}
		bucketLocked := true
		request := fixedDispatchRequest{run: prepared, dispatch: dispatch, settings: r.settings, entry: newDispatchCommand(prepared, dispatch)}
		authorize, prepare := r.dispatchActions(&request, &bucketLocked, nil, &project, nil)
		stored, err := r.applyDispatchInTransaction(ctx, request.entry, authorize, prepare)
		if err != nil {
			return zero, err
		}
		if !stored.created {
			return zero, errors.New("MongoDB issue dispatch is missing its task receipt")
		}
		result, err := r.publishIssueDispatch(ctx, &issues, doc, issue, command, stored.run, imported)
		if err != nil {
			return zero, err
		}
		if command.Calendar != nil {
			if err := r.finishCalendarOccurrence(ctx, calendar, command.Calendar.ID, "succeeded", "", result.Task.ID, result.Run.ID); err != nil {
				return zero, err
			}
		}
		if command.ProjectSchedule != nil {
			if err := projectSchedules.finishProjectSchedule(ctx, projectSchedule, projectOccurrence, "succeeded", "", result.Task.ID, result.Run.ID); err != nil {
				return zero, err
			}
		}
		return result, nil
	})
}

func (r *IssuesRepo) lockIssueDispatchSource(ctx context.Context, intent IssueDispatchIntent) (issueDoc, error) {
	doc, err := r.lockIssue(ctx, intent.IssueID)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return issueDoc{}, issuestore.ErrIssueNotFound
	}
	if err != nil {
		return issueDoc{}, err
	}
	if doc.ProjectID != intent.ProjectID {
		return issueDoc{}, issuestore.ErrIssueScopeChanged
	}
	if doc.Deleting {
		return issueDoc{}, issuestore.ErrIssueDeleting
	}
	return doc, nil
}

func (r *RunsRepo) issueDispatchReceipt(ctx context.Context, intent IssueDispatchIntent) (issueDispatchReceipt, error) {
	var receipt issueDispatchReceipt
	err := r.db.Collection(issueDispatchReceipts).FindOne(ctx, idFilter(issueDispatchIdentity(intent))).Decode(&receipt)
	return receipt, err
}

func (r *RunsRepo) resolveIssueDispatch(ctx context.Context, intent IssueDispatchIntent, receipt issueDispatchReceipt) (IssueDispatchResult, error) {
	var zero IssueDispatchResult
	if receipt.ProjectID != intent.ProjectID || receipt.ActorID != intent.ActorID ||
		receipt.Fingerprint != intent.Fingerprint || receipt.Task.DispatchMode != intent.Mode {
		return zero, runstore.ErrRunDispatchConflict
	}
	if receipt.ID != issueDispatchIdentity(intent) ||
		receipt.Task.ID != receipt.TaskID || receipt.Task.RunID != receipt.RunID || receipt.Task.IssueID != intent.IssueID ||
		receipt.Task.WorkflowID != receipt.WorkflowID || receipt.RunID == "" {
		return zero, errors.New("inconsistent MongoDB issue dispatch receipt")
	}
	task, err := r.issueDispatchReceiptTask(ctx, receipt)
	if err != nil {
		return zero, err
	}
	dispatch := issueRunDispatch(intent)
	key := dispatchID{ProjectID: intent.ProjectID, Key: dispatch.DispatchKey}
	var stored dispatchCommand
	err = r.db.Collection(dispatchCommands).FindOne(ctx, idFilter(key)).Decode(&stored)
	if errors.Is(err, mongo.ErrNoDocuments) || err == nil && (stored.RunID != receipt.RunID || stored.Fingerprint != intent.Fingerprint) {
		return zero, errors.New("MongoDB issue dispatch receipt does not match its Run command")
	}
	if err != nil {
		return zero, err
	}
	run, err := r.resolveDispatch(ctx, stored, intent.Fingerprint)
	if err != nil {
		return zero, err
	}
	if run.ExecutionContext.IssueID != receipt.ID.IssueID || run.ExecutionContext.TaskID != receipt.TaskID || run.WorkflowID != receipt.WorkflowID {
		return zero, errors.New("MongoDB issue dispatch receipt does not match its Run")
	}
	return IssueDispatchResult{Task: task, Run: run}, nil
}

func (r *RunsRepo) checkIssueDispatchLane(ctx context.Context, intent IssueDispatchIntent, workflowID string) error {
	if intent.Mode == "scheduled" {
		workflowID = ""
	}
	history, err := r.issueDispatchHistory(ctx, intent.IssueID, workflowID)
	if err != nil {
		return err
	}
	if intent.Mode == "rerun" {
		if !history {
			return ErrIssueDispatchRerunMissing
		}
	} else if history {
		return ErrIssueDispatchAlreadyStarted
	}
	return nil
}

func (r *RunsRepo) issueDispatchHistory(ctx context.Context, issueID, workflowID string) (bool, error) {
	filter := bson.D{{Key: "_id.issue_id", Value: issueID}}
	if workflowID != "" {
		filter = append(filter, bson.E{Key: "workflow_id", Value: workflowID})
	}
	opts := options.FindOne().SetProjection(bson.D{{Key: "_id", Value: 1}})
	err := r.db.Collection(issueDispatchReceipts).FindOne(ctx, filter, opts).Err()
	if !errors.Is(err, mongo.ErrNoDocuments) {
		return err == nil, err
	}
	historical, err := r.importedIssueDispatchHistory(ctx, issueID, workflowID)
	if err != nil || historical {
		return historical, err
	}

	// v17 could already hold issue-linked Runs without an issue task receipt.
	// Consult the original roots without inventing tasks or including sub-LOOPs.
	filter = bson.D{{Key: "access.issue_id", Value: issueID}, {Key: "parent_run_id", Value: ""}}
	if workflowID == "" {
		err := r.db.Collection(runSnapshots).FindOne(ctx, filter, opts).Err()
		if errors.Is(err, mongo.ErrNoDocuments) {
			return false, nil
		}
		return err == nil, err
	}
	projection := options.Find().SetProjection(bson.D{{Key: "payload", Value: 1}}).SetBatchSize(64)
	rows, err := r.db.Collection(runSnapshots).Find(ctx, filter, projection)
	if err != nil {
		return false, err
	}
	defer rows.Close(ctx)
	for rows.Next(ctx) {
		var row struct {
			Payload []byte `bson:"payload"`
		}
		if err := rows.Decode(&row); err != nil {
			return false, err
		}
		var run struct {
			WorkflowID string `json:"workflowId"`
		}
		if err := json.Unmarshal(row.Payload, &run); err != nil {
			return false, err
		}
		if run.WorkflowID == "" || run.WorkflowID == workflowID {
			return true, nil
		}
	}
	return false, rows.Err()
}

func (r *RunsRepo) publishIssueDispatch(ctx context.Context, issues *IssuesRepo, doc issueDoc, issue domain.Issue,
	command IssueDispatchCommand, run domain.Run, imported domain.Task,
) (IssueDispatchResult, error) {
	status := "running"
	if run.Status == "queued" {
		status = "queued"
	}
	intent := command.DispatchIntent
	origin := command.TriggerOrigin
	if origin == "" {
		origin = "manual"
		if intent.Mode == "scheduled" {
			origin = "timer"
		}
	}
	task := domain.Task{
		ID: run.ExecutionContext.TaskID, IssueID: issue.ID, WorkflowID: run.WorkflowID, RunID: run.ID, AgentID: issue.AssigneeID,
		Status: status, DispatchMode: intent.Mode, ScheduleJobID: command.ScheduleJobID, TriggerOrigin: origin, Repository: run.Repository,
		CreatedAt: run.UpdatedAt, UpdatedAt: run.UpdatedAt,
	}
	var importedFrom *issueDispatchAttemptID
	if imported.ID != "" {
		importedFrom = &issueDispatchAttemptID{TaskID: imported.ID, Generation: imported.DispatchGeneration}
		task.CreatedAt = imported.CreatedAt
		task.DispatchGeneration = imported.DispatchGeneration + 1
		task.DispatchReservedAt = &run.UpdatedAt
	}
	issue.LatestTaskID, issue.Status = task.ID, "in_progress"
	if issue.WithoutSOP() {
		issue.SOPMode, issue.AutomationState = domain.IssueSOPUse, "eligible"
	}
	switch {
	case issue.WorkflowID == "":
		issue.WorkflowID = run.WorkflowID
		if len(issue.SOPBindings) == 1 {
			issue.SOPBindings[0].WorkflowID = run.WorkflowID
		}
	case issue.WorkflowID != run.WorkflowID && len(issue.SOPBindings) <= 1:
		started, err := r.issueDispatchHistory(ctx, issue.ID, issue.WorkflowID)
		if err != nil {
			return IssueDispatchResult{}, err
		}
		if !started {
			issue.WorkflowID = run.WorkflowID
			if len(issue.SOPBindings) == 1 {
				issue.SOPBindings[0].WorkflowID = run.WorkflowID
			}
		}
	}
	detail := "触发 LOOP"
	if intent.Mode == "rerun" {
		detail = "重新运行 LOOP"
	}
	issue.AppendOperation(domain.IssueOperation{At: run.UpdatedAt, ActorUserID: intent.ActorID, Action: "dispatch", Detail: detail})
	sequence, err := r.nextIssueDispatchSequence(ctx, doc)
	if err != nil {
		return IssueDispatchResult{}, err
	}
	doc.DispatchSequence = sequence
	if _, err := issues.saveIssue(ctx, issue, doc, true, false); err != nil {
		return IssueDispatchResult{}, err
	}
	lane := "first"
	if intent.Mode == "rerun" {
		lane = "rerun"
	}
	var bindings []deliveryBinding
	if origin == "manual" && importedFrom == nil {
		bindings, err = r.freezeDeliveryBindings(ctx, run)
		if err != nil {
			return IssueDispatchResult{}, err
		}
	}
	receipt := issueDispatchReceipt{Bindings: bindings, ID: issueDispatchIdentity(intent), ProjectID: intent.ProjectID, Fingerprint: intent.Fingerprint, ActorID: intent.ActorID,
		WorkflowID: run.WorkflowID, Lane: lane, IssueSequence: sequence, TaskID: task.ID, RunID: run.ID, AppliedAt: run.UpdatedAt, Task: task,
		Progress: &issueTaskProgress{Status: task.Status, RunRevision: run.Revision, UpdatedAt: task.UpdatedAt}, ImportedFrom: importedFrom}
	if _, err := r.db.Collection(issueDispatchReceipts).InsertOne(ctx, receipt); err != nil {
		// The issue document already serializes its keys and lanes. An
		// unmatched unique collision cannot be treated as a successful retry.
		if mongo.IsDuplicateKeyError(err) {
			return IssueDispatchResult{}, runstore.ErrRunDispatchConflict
		}
		return IssueDispatchResult{}, err
	}
	return IssueDispatchResult{Task: task, Run: run, Created: true}, nil
}
