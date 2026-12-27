// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"slices"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/issuestore"
	"agentflow/internal/runstore"

	"github.com/gocql/gocql"
)

const issueDispatchPublicationKind = 7

func (r *IssuesRepo) applyIssueDispatchBatch(batch *gocql.Batch) (bool, error) {
	applied, iter, err := r.session.MapExecuteBatchCAS(batch, make(map[string]any))
	if iter != nil {
		err = errors.Join(err, iter.Close())
	}
	return applied, err
}

func (r *IssuesRepo) insertIssueDispatchRow(batch *gocql.Batch, row scyllaIssueRecord, kind int, entry string, op gocql.UUID, payload []byte) {
	batch.Query("INSERT INTO "+r.authority+" (issue_id,kind,entry_id,project_id,operation_id,payload) VALUES (?,?,?,?,?,?) IF NOT EXISTS",
		row.id, kind, entry, row.project, op, payload)
}

func (r *IssuesRepo) beginIssueDispatch(ctx context.Context, row scyllaIssueRecord, receipt scyllaIssueDispatchReceipt) (bool, error) {
	if !receipt.valid() || receipt.WorkflowFence != nil || row.dispatchKey != "" || row.revision != receipt.HeadRevision || row.revision == math.MaxInt64 || row.executionLinks == math.MaxInt64 {
		return false, errIssueContentInvalid
	}
	op, err := gocql.RandomUUID()
	if err != nil {
		return false, err
	}
	mutation, err := r.reserveIssueDispatchWorkflow(ctx, &receipt, op)
	if err != nil {
		return false, err
	}
	return r.commitIssueDispatchReservation(ctx, row, receipt, op, mutation)
}

func (r *IssuesRepo) commitIssueDispatchReservation(ctx context.Context, row scyllaIssueRecord, receipt scyllaIssueDispatchReceipt,
	op gocql.UUID, mutation *issueWorkflowMutation,
) (bool, error) {
	payload, err := json.Marshal(receipt)
	if err != nil {
		return false, err
	}
	link := receipt.link()
	binding, err := json.Marshal(link)
	if err != nil {
		return false, err
	}
	batch := r.issueExecutionBatch(ctx)
	batch.Query("UPDATE "+r.authority+" SET revision=?,operation_id=?,dispatch_reservation=?,execution_links=?,execution_pending=?"+
		" WHERE issue_id=? AND kind=0 AND entry_id='' IF revision=? AND project_id=?",
		row.revision+1, op, receipt.Intent.Key, row.executionLinks+1, row.executionPending+1, row.id, row.revision, row.project)
	r.insertIssueDispatchRow(batch, row, issueDispatchReceiptKind, receipt.Intent.Key, op, payload)
	r.insertIssueDispatchRow(batch, row, issueExecutionHistoryKind, link.RunID, op, binding)
	r.insertIssueDispatchRow(batch, row, issueExecutionPendingKind, link.RunID, op, binding)
	r.insertIssueDispatchRow(batch, row, issueExecutionTaskKind, link.TaskID, op, binding)
	if mutation != nil {
		if err := r.insertIssueWorkflowOutcome(batch, mutation, issueWorkflowApplied); err != nil {
			return false, err
		}
	}
	applied, err := r.applyIssueDispatchBatch(batch)
	if err != nil {
		return r.recoverIssueDispatchCommit(ctx, receipt, err)
	}
	if !applied && mutation != nil {
		return false, r.rejectIssueWorkflowMutation(ctx, mutation)
	}
	return applied, nil
}

func (r *IssuesRepo) decideIssueDispatch(ctx context.Context, row scyllaIssueRecord, receipt scyllaIssueDispatchReceipt, denial string) (bool, error) {
	if row.dispatchKey != receipt.Intent.Key || row.revision == math.MaxInt64 || receipt.State != issueDispatchReserved || row.executionPending < 1 {
		return false, errIssueContentInvalid
	}
	op, err := gocql.RandomUUID()
	if err != nil {
		return false, err
	}
	batch := r.issueExecutionBatch(ctx)
	link := receipt.link()
	if denial != "" {
		receipt.State, receipt.Denial, receipt.Draft = issueDispatchDenied, denial, nil
		batch.Query("UPDATE "+r.authority+" SET revision=?,operation_id=?,dispatch_reservation='',execution_links=?,execution_pending=?"+
			" WHERE issue_id=? AND kind=0 AND entry_id='' IF revision=? AND project_id=?",
			row.revision+1, op, row.executionLinks-1, row.executionPending-1, row.id, row.revision, row.project)
		remove := "DELETE FROM " + r.authority + " WHERE issue_id=? AND kind=? AND entry_id=?"
		batch.Query(remove, row.id, issueExecutionHistoryKind, link.RunID)
		batch.Query(remove, row.id, issueExecutionPendingKind, link.RunID)
		batch.Query(remove, row.id, issueExecutionTaskKind, link.TaskID)
	} else {
		receipt.State = issueDispatchArmed
		batch.Query("UPDATE "+r.authority+" SET revision=?,operation_id=? WHERE issue_id=? AND kind=0 AND entry_id='' IF revision=? AND project_id=?",
			row.revision+1, op, row.id, row.revision, row.project)
		if receipt.Intent.Mode == "primary" || receipt.Intent.Mode == "scheduled" {
			binding, err := json.Marshal(link)
			if err != nil {
				return false, err
			}
			r.insertIssueDispatchRow(batch, row, issueDispatchLaneKind, receipt.Task.WorkflowID, op, binding)
		}
	}
	payload, err := json.Marshal(receipt)
	if err != nil || !receipt.valid() {
		return false, errors.Join(errIssueContentInvalid, err)
	}
	batch.Query("UPDATE "+r.authority+" SET operation_id=?,payload=? WHERE issue_id=? AND kind=? AND entry_id=? IF operation_id=?",
		op, payload, row.id, issueDispatchReceiptKind, receipt.Intent.Key, receipt.operation)
	applied, err := r.applyIssueDispatchBatch(batch)
	if err != nil {
		return r.recoverIssueDispatchCommit(ctx, receipt, err)
	}
	return applied, nil
}

func (r *IssuesRepo) publishIssueDispatch(ctx context.Context, row scyllaIssueRecord, issue domain.Issue, receipt scyllaIssueDispatchReceipt, run domain.Run) (bool, error) {
	if row.dispatchKey != receipt.Intent.Key || row.revision == math.MaxInt64 || receipt.State != issueDispatchArmed || !receipt.matchesRun(run) {
		return false, errIssueContentInvalid
	}
	prior := issue
	issue.LatestTaskID, issue.Status = receipt.Task.ID, "in_progress"
	binding, err := issueBindingFingerprint(issue)
	if err != nil {
		return false, err
	}
	if binding == receipt.Binding.Fingerprint && issue.WorkflowID == receipt.Binding.WorkflowID {
		if issue.WithoutSOP() {
			issue.SOPMode, issue.AutomationState = domain.IssueSOPUse, "eligible"
		}
		if receipt.Binding.Rebind {
			issue.WorkflowID = receipt.Task.WorkflowID
			if len(issue.SOPBindings) == 1 {
				issue.SOPBindings = slices.Clone(issue.SOPBindings)
				issue.SOPBindings[0].WorkflowID = issue.WorkflowID
			}
		}
	}
	detail := "触发 LOOP"
	if receipt.Intent.Mode == "rerun" {
		detail = "重新运行 LOOP"
	}
	issue.AppendOperation(domain.IssueOperation{At: run.CreatedAt, ActorUserID: receipt.Intent.ActorID, Action: "dispatch", Detail: detail})
	updated, err := issuestore.PrepareIssueForSave(issue, prior, true, false, row.now)
	if err != nil {
		return false, err
	}
	top, err := json.Marshal(updated)
	if err != nil || len(top) > issueContentLimit {
		return false, errors.Join(errIssueContentInvalid, err)
	}
	op, err := gocql.RandomUUID()
	if err != nil {
		return false, err
	}
	receipt.State, receipt.Draft = issueDispatchPublished, nil
	payload, err := json.Marshal(receipt)
	if err != nil {
		return false, err
	}
	link := receipt.link()
	proof, err := json.Marshal(link)
	if err != nil {
		return false, err
	}
	batch := r.issueExecutionBatch(ctx)
	batch.Query("UPDATE "+r.authority+" SET revision=?,operation_id=?,dispatch_reservation='',payload=? WHERE issue_id=? AND kind=0 AND entry_id='' IF revision=? AND project_id=?",
		row.revision+1, op, top, row.id, row.revision, row.project)
	batch.Query("UPDATE "+r.authority+" SET operation_id=?,payload=? WHERE issue_id=? AND kind=? AND entry_id=? IF operation_id=?",
		op, payload, row.id, issueDispatchReceiptKind, receipt.Intent.Key, receipt.operation)
	r.insertIssueDispatchRow(batch, row, issueDispatchPublicationKind, link.RunID, op, proof)
	applied, err := r.applyIssueDispatchBatch(batch)
	if err != nil {
		return r.recoverIssueDispatchCommit(ctx, receipt, err)
	}
	return applied, nil
}

func (r *RunsRepo) allocateIssueDispatch(ctx context.Context, issues *IssuesRepo, expected scyllaIssueDispatchReceipt) (domain.Run, error) {
	if !r.issueDispatchEnabled || expected.State != issueDispatchArmed {
		return domain.Run{}, runstore.ErrRunDispatchRequired
	}
	receipt, found, err := issues.readIssueDispatch(ctx, expected.Intent.IssueID, expected.Intent.Key)
	if err != nil {
		return domain.Run{}, err
	}
	if !found || receipt.Intent != expected.Intent || receipt.HeadRevision != expected.HeadRevision ||
		receipt.Task.ID != expected.Task.ID || receipt.Task.DispatchGeneration != expected.Task.DispatchGeneration {
		return domain.Run{}, errIssueContentInvalid
	}
	if err := r.requireIssueCalendarAuthorization(ctx, receipt); err != nil {
		return domain.Run{}, err
	}
	link := receipt.link()
	dispatch := runstore.Dispatch{ProjectID: link.ProjectID, DispatchKey: link.DispatchKey, Fingerprint: link.Fingerprint}
	if receipt.State == issueDispatchPublished {
		command, err := r.readDispatchCommand(ctx, link.ProjectID, link.DispatchKey)
		if err != nil {
			return domain.Run{}, err
		}
		return command.resolve(link.ProjectID, link.DispatchKey, link.Fingerprint)
	}
	if receipt.State != issueDispatchArmed {
		return domain.Run{}, runstore.ErrRunDispatchRequired
	}
	run, err := receipt.draftRun()
	if err != nil {
		return domain.Run{}, err
	}
	command, _, err := r.reserveAuthorizedCommand(ctx, dispatch, &run, &fixedRunAdmissionEvidence{RunnerID: run.ExecutionContext.ExecutionRunnerID})
	if err != nil {
		return domain.Run{}, err
	}
	if command.fixedAdmission == nil || issueExecutionLinkFor(command) != link || !receipt.matchesRun(command.run) ||
		command.fixedAdmission.RunnerID != run.ExecutionContext.ExecutionRunnerID {
		return domain.Run{}, errIssueContentInvalid
	}
	return command.resolve(link.ProjectID, link.DispatchKey, link.Fingerprint)
}

func (r *RunsRepo) requireIssueDispatchPublication(ctx context.Context, run domain.Run) error {
	if !r.issueDispatchEnabled || run.ExecutionContext.IssueID == "" {
		return nil
	}
	issues := IssuesRepo{session: r.session, authority: issueAuthorityForCommands(r.table)}
	link, found, err := issues.readIssueExecutionLink(ctx, run.ExecutionContext.IssueID, issueExecutionHistoryKind, run.ID)
	if err != nil {
		return err
	}
	if !found || link.RunID != run.ID || link.ProjectID != run.ExecutionContext.ProjectID || link.TaskID != run.ExecutionContext.TaskID {
		return errIssueContentInvalid
	}
	if !issueRunKeyPattern.MatchString(link.DispatchKey) {
		return nil
	}
	proof, found, err := issues.readIssueExecutionLink(ctx, link.IssueID, issueDispatchPublicationKind, link.RunID)
	if err == nil && (!found || proof != link) {
		return errIssueDispatchProjectionPending
	}
	return err
}

func (r *IssuesRepo) settleIssueDispatchProgress(ctx context.Context, row scyllaIssueRecord, issue domain.Issue, receipt scyllaIssueDispatchReceipt, run domain.Run) (bool, error) {
	if receipt.State != issueDispatchPublished || !receipt.matchesRun(run) || row.id != receipt.Intent.IssueID || row.project != receipt.Intent.ProjectID {
		return false, errIssueContentInvalid
	}
	link, pending, err := r.readIssueExecutionLink(ctx, row.id, issueExecutionPendingKind, run.ID)
	if err != nil {
		return false, err
	}
	if pending && (link != receipt.link() || row.executionPending == 0) || row.revision == math.MaxInt64 {
		return false, errIssueContentInvalid
	}
	status := issue.Status
	if issue.LatestTaskID == receipt.Task.ID {
		status = issuestore.IssueStatusFromLatestTask(issue, issuestore.TaskStatusFromRun(run.Status))
	}
	if status == issue.Status && !pending {
		return true, nil
	}
	payload := row.payload
	if status != issue.Status {
		previous := issue
		issue.Status = status
		updated, err := issuestore.PrepareIssueForSave(issue, previous, true, false, row.now)
		if err != nil {
			return false, err
		}
		payload, err = json.Marshal(updated)
		if err != nil || len(payload) > issueContentLimit {
			return false, errors.Join(errIssueContentInvalid, err)
		}
		if !pending {
			return r.commitIssue(ctx, row, updated, payload, nil, true)
		}
	}
	op, err := gocql.RandomUUID()
	if err != nil {
		return false, err
	}
	batch := r.issueExecutionBatch(ctx)
	batch.Query("UPDATE "+r.authority+" SET revision=?,operation_id=?,payload=?,execution_pending=? WHERE issue_id=? AND kind=0 AND entry_id='' IF revision=? AND project_id=?",
		row.revision+1, op, payload, row.executionPending-1, row.id, row.revision, row.project)
	batch.Query("DELETE FROM "+r.authority+" WHERE issue_id=? AND kind=? AND entry_id=?", row.id, issueExecutionPendingKind, run.ID)
	applied, err := r.applyIssueDispatchBatch(batch)
	if err == nil {
		return applied, nil
	}
	proof, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	current, found, readErr := r.issueRecord(proof, row.id, issueExecution)
	if readErr == nil && found && current.operation == op && current.revision == row.revision+1 {
		return true, nil
	}
	return false, errors.Join(ErrIssueContentCommitUnknown, err, readErr)
}

func issueDispatchTask(issue domain.Issue, intent issuestore.DispatchIntent, draft domain.Run, at time.Time) domain.Task {
	return domain.Task{ID: draft.ExecutionContext.TaskID, IssueID: issue.ID, WorkflowID: draft.WorkflowID, RunID: draft.ID,
		AgentID: issue.AssigneeID, Status: "queued", DispatchMode: intent.Mode, TriggerOrigin: "manual", Repository: draft.Repository,
		CreatedAt: at, UpdatedAt: at}
}
