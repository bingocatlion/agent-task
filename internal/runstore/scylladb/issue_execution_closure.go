// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"strings"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/issuestore"

	"github.com/gocql/gocql"
)

type issueExecutionClosure struct {
	issues *IssuesRepo
	runs   *RunsRepo
	tasks  *RunnerTasksRepo
}

func NewIssueExecutionClosure(issues *IssuesRepo, runs *RunsRepo, tasks *RunnerTasksRepo) (issuestore.Closure, error) {
	if issues == nil || runs == nil || tasks == nil || !runs.issueExecutionFence || issues.session != runs.session ||
		issues.session != tasks.session || strings.TrimSuffix(issues.authority, issueContentTable) != strings.TrimSuffix(runs.table, runCommandTable) ||
		strings.TrimSuffix(issues.authority, issueContentTable) != strings.TrimSuffix(tasks.authority, taskAuthorityTable) {
		return nil, errors.New("ScyllaDB Issue closure requires current Issue, Run and Runner task authority in the same keyspace")
	}
	return &issueExecutionClosure{issues: issues, runs: runs, tasks: tasks}, nil
}

func (r *issueExecutionClosure) IssueClosureState(ctx context.Context, issue domain.Issue) (issuestore.ClosureState, error) {
	if issue.ProjectID == "" {
		return issuestore.ClosureState{}, nil
	}
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	row, current, err := r.currentIssue(ctx, issue.ID, issue.ProjectID)
	if err != nil {
		return issuestore.ClosureState{}, err
	}
	if row.deletionState != "" {
		return issuestore.ClosureState{}, nil
	}
	_, err = r.readyToChangeClosure(ctx, row, current)
	if errors.Is(err, issuestore.ErrIssueCloseBusy) || errors.Is(err, issuestore.ErrIssueEditStale) {
		return issuestore.ClosureState{}, nil
	}
	if err != nil {
		return issuestore.ClosureState{}, err
	}
	return issuestore.ClosureState{CanClose: !strings.EqualFold(current.Status, "closed"), CanReopen: reopenScyllaIssueAllowed(current) == nil}, nil
}

func (r *issueExecutionClosure) CloseExecutionIssue(ctx context.Context, issueID, projectID string, actor issuestore.ClosureActor) (domain.Issue, error) {
	return r.changeClosure(ctx, issueID, projectID, actor, false)
}

func (r *issueExecutionClosure) ReopenExecutionIssue(ctx context.Context, issueID, projectID string, actor issuestore.ClosureActor) (domain.Issue, error) {
	return r.changeClosure(ctx, issueID, projectID, actor, true)
}

type issueClosureGrant struct {
	accountVersion int64
	accountNonce   gocql.UUID
	projectVersion int64
	rosterVersion  int64
}

func (r *issueExecutionClosure) authorize(ctx context.Context, projectID string, actor issuestore.ClosureActor) (issueClosureGrant, error) {
	login, valid := accountLogin(actor.Login)
	if actor.ID <= 0 || !valid {
		return issueClosureGrant{}, issuestore.ErrIssueEditForbidden
	}
	account, err := r.issues.accounts.readAccount(ctx, actor.ID, false)
	if err != nil {
		return issueClosureGrant{}, err
	}
	if account.state != accountActive || account.canonical != login {
		return issueClosureGrant{}, issuestore.ErrIssueEditForbidden
	}
	project, found, err := r.issues.projects.readRecord(ctx, projectID, false)
	if err != nil {
		return issueClosureGrant{}, err
	}
	if !found || !project.archived.IsZero() || !(actor.AllowlistedAdmin || domain.IsPlatformAdmin(account.identity()) || project.membership().HasWritableMember(actor.ID)) {
		return issueClosureGrant{}, issuestore.ErrIssueEditForbidden
	}
	return issueClosureGrant{account.version, account.nonce, project.version, project.rosterVersion}, nil
}

func (r *issueExecutionClosure) currentIssue(ctx context.Context, id, project string) (scyllaIssueRecord, domain.Issue, error) {
	row, found, err := r.issues.issueRecord(ctx, id, issuePayload|issueExecution)
	if err != nil {
		return row, domain.Issue{}, err
	}
	if !found {
		return row, domain.Issue{}, issuestore.ErrIssueNotFound
	}
	if project == "" || row.project != project {
		return row, domain.Issue{}, issuestore.ErrIssueScopeChanged
	}
	issue, err := row.issue()
	return row, issue, err
}

func (r *issueExecutionClosure) readyToChangeClosure(ctx context.Context, row scyllaIssueRecord, issue domain.Issue) ([]issueExecutionLink, error) {
	if issue.Clarification.Status == "analyzing" {
		return nil, issuestore.ErrIssueCloseBusy
	}
	if issue.LatestTaskID != "" {
		link, found, err := r.issues.readIssueExecutionLink(ctx, row.id, issueExecutionTaskKind, issue.LatestTaskID)
		if err != nil {
			return nil, err
		}
		if !found || link.TaskID != issue.LatestTaskID || link.ProjectID != row.project {
			imports, err := r.issues.readImportedIssueHistory(ctx, row.id, row.project)
			if err != nil {
				return nil, err
			}
			if found || imports.tasks[issue.LatestTaskID].task.ID == "" {
				return nil, issuestore.ErrIssueCloseBusy
			}
		}
	}
	pending, err := r.issues.pendingIssueExecution(ctx, row)
	if err != nil {
		return nil, err
	}
	for _, link := range pending {
		settled, err := r.runs.verifyIssueExecutionSettled(ctx, r.tasks, link)
		if err != nil {
			return nil, err
		}
		if !settled {
			return nil, issuestore.ErrIssueCloseBusy
		}
	}
	return pending, nil
}

func reopenScyllaIssueAllowed(issue domain.Issue) error {
	if !strings.EqualFold(issue.Status, "closed") && !issue.DeliveryLocked() {
		return issuestore.ErrIssueReopenUnavailable
	}
	if issue.TrackerClosed() {
		return issuestore.ErrIssueReopenTracker
	}
	return nil
}

func (r *issueExecutionClosure) changeClosure(ctx context.Context, id, project string, actor issuestore.ClosureActor, reopen bool) (domain.Issue, error) {
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	for range issueMutationAttempts {
		before, err := r.authorize(ctx, project, actor)
		if err != nil {
			return domain.Issue{}, err
		}
		row, issue, err := r.currentIssue(ctx, id, project)
		if err != nil {
			return domain.Issue{}, err
		}
		if err := row.issueWriteError(); err != nil {
			return domain.Issue{}, err
		}
		if reopen {
			if err := reopenScyllaIssueAllowed(issue); err != nil {
				return domain.Issue{}, err
			}
		}
		pending, err := r.readyToChangeClosure(ctx, row, issue)
		if errors.Is(err, issuestore.ErrIssueEditStale) {
			continue
		}
		if err != nil {
			return domain.Issue{}, err
		}
		// Grant and Issue are separate partitions. Revalidate the direct source
		// grant bracketing evidence verification, then CAS the exact Issue scope
		// and generation. Revocation does not require moving the Issue partition.
		after, err := r.authorize(ctx, project, actor)
		if err != nil {
			return domain.Issue{}, err
		}
		if before != after {
			continue
		}
		if int64(len(pending)) < row.executionPending {
			if _, err := r.issues.commitIssueClosure(ctx, row, issue, pending); err != nil {
				return domain.Issue{}, err
			}
			continue
		}
		old := issue
		changed := applyScyllaIssueClosure(&issue, actor, row.now, reopen)
		if changed {
			issue, err = issuestore.PrepareIssueForSave(issue, old, true, false, row.now)
			if err != nil {
				return domain.Issue{}, err
			}
		}
		if !changed && len(pending) == 0 {
			return issue, nil
		}
		applied, err := r.issues.commitIssueClosure(ctx, row, issue, pending)
		if err != nil || applied {
			return issue, err
		}
	}
	return domain.Issue{}, issuestore.ErrIssueEditStale
}

func applyScyllaIssueClosure(issue *domain.Issue, actor issuestore.ClosureActor, at time.Time, reopen bool) bool {
	operation := domain.IssueOperation{Actor: actor.Name, ActorUserID: actor.ID, At: at}
	if reopen {
		if issue.DeliveryLocked() {
			issue.DeliveryState = "reopened"
		}
		issue.DeliveryUpdatedAt = at
		issue.Status, issue.CloseSource, issue.AutomationState = "todo", "", "eligible"
		operation.Action, operation.Detail = "reopen", "重新打开需求"
	} else {
		if strings.EqualFold(issue.Status, "closed") {
			return false
		}
		issue.Status, issue.CloseSource, issue.AutomationState = "closed", "manual", "ignored"
		operation.Action, operation.Detail = "close", "手动关闭需求"
	}
	issue.AppendOperation(operation)
	return true
}

func (r *IssuesRepo) commitIssueClosure(ctx context.Context, row scyllaIssueRecord, issue domain.Issue, pending []issueExecutionLink) (bool, error) {
	remaining := row.executionPending - int64(len(pending))
	if row.revision == math.MaxInt64 || remaining < 0 || len(pending) > issueExecutionProofLimit {
		return false, errIssueContentInvalid
	}
	payload, err := json.Marshal(issue)
	if err != nil || len(payload) > issueContentLimit {
		return false, apperr.New(apperr.Invalid, "issue content exceeds the supported size")
	}
	if len(pending) == 0 {
		return r.commitIssue(ctx, row, issue, payload, nil, true)
	}
	op, err := gocql.RandomUUID()
	if err != nil {
		return false, err
	}
	mutation, err := r.reserveIssueWorkflowChanges(ctx, row, issue, payload, op)
	if err != nil {
		return false, err
	}
	batch := r.issueExecutionBatch(ctx)
	batch.Query("UPDATE "+r.authority+" SET revision=?,operation_id=?,payload=?,execution_pending=?"+
		" WHERE issue_id=? AND kind=0 AND entry_id='' IF revision=? AND project_id=?",
		row.revision+1, op, payload, remaining, row.id, row.revision, row.project)
	for _, link := range pending {
		batch.Query("DELETE FROM "+r.authority+" WHERE issue_id=? AND kind=? AND entry_id=?", row.id, issueExecutionPendingKind, link.RunID)
	}
	if mutation != nil {
		return r.applyIssueWorkflowMutation(ctx, batch, mutation)
	}
	applied, iter, err := r.session.MapExecuteBatchCAS(batch, make(map[string]any))
	if iter != nil {
		err = errors.Join(err, iter.Close())
	}
	if err == nil {
		return applied, nil
	}
	proof, stop := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer stop()
	current, found, readErr := r.issueRecord(proof, row.id, issueExecution)
	if readErr == nil && found && current.operation == op && current.revision == row.revision+1 && current.executionPending == remaining {
		return true, nil
	}
	return false, errors.Join(ErrIssueContentCommitUnknown, err)
}
