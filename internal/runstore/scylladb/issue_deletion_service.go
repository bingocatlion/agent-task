// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"

	"agentflow/internal/domain"
	"agentflow/internal/issuestore"

	"github.com/gocql/gocql"
)

type issueDeletionCommand struct {
	ID         gocql.UUID `json:"id"`
	IssueID    string     `json:"issueId"`
	ProjectID  string     `json:"projectId"`
	ActorID    int64      `json:"actorId"`
	Force      bool       `json:"force"`
	State      string     `json:"state"`
	History    int64      `json:"history"`
	Count      int64      `json:"count"`
	After      string     `json:"after,omitempty"`
	Snapshot   gocql.UUID `json:"imageSnapshot,omitempty"`
	AcceptedMS int64      `json:"acceptedMs"`
	FinishedMS int64      `json:"finishedMs,omitempty"`
	writeOp    gocql.UUID
}

func (c issueDeletionCommand) valid() bool {
	if c.ID == (gocql.UUID{}) || !validProjectID(c.IssueID) || !validProjectID(c.ProjectID) || c.ActorID <= 0 || c.AcceptedMS <= 0 ||
		c.History < 0 || c.Count < 0 || c.Count > c.History || c.History > 0 && !c.Force || (c.Count == 0) != (c.After == "") {
		return false
	}
	if c.After != "" {
		if _, err := commandAddress(c.After); err != nil {
			return false
		}
	}
	switch c.State {
	case issueDeletionAuditing, issueDeletionApplying:
		return c.History > 0 && c.FinishedMS == 0 && c.Snapshot == (gocql.UUID{})
	case issueDeletionRetiring:
		return c.Count == c.History && c.FinishedMS == 0
	case issueDeletionComplete:
		return c.Count == c.History && c.FinishedMS >= c.AcceptedMS && c.Snapshot == (gocql.UUID{})
	default:
		return false
	}
}

type issueExecutionDeletion struct {
	closure   *issueExecutionClosure
	admission *FixedAdmissionCoordinator
}

var _ issuestore.ExecutionDeletion = (*issueExecutionDeletion)(nil)

func NewIssueExecutionDeletion(issues *IssuesRepo, admission *FixedAdmissionCoordinator, tasks *RunnerTasksRepo) (issuestore.ExecutionDeletion, error) {
	if issues == nil || !issues.deletionEnabled || admission == nil || admission.runs == nil || !admission.runs.issueDeletionEnabled ||
		admission.queue == nil || admission.queue.session != issues.session {
		return nil, errors.New("ScyllaDB Issue deletion requires current Issue, Run and Runner admission authority")
	}
	closure, err := NewIssueExecutionClosure(issues, admission.runs, tasks)
	if err != nil {
		return nil, err
	}
	return &issueExecutionDeletion{closure: closure.(*issueExecutionClosure), admission: admission}, nil
}

func (r *issueExecutionDeletion) IssueDeletionProjectID(ctx context.Context, issueID string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	row, found, err := r.closure.issues.issueRecord(ctx, issueID, 0)
	if err != nil {
		return "", err
	}
	if !found || row.project == "" {
		return "", issuestore.ErrIssueNotFound
	}
	return row.project, nil
}

func (r *issueExecutionDeletion) IssueDeletionState(ctx context.Context, issue domain.Issue) (issuestore.DeletionState, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	row, found, err := r.closure.issues.issueRecord(ctx, issue.ID, issueExecution|issueDispatch)
	if err != nil || !found {
		return issuestore.DeletionState{}, false, err
	}
	if row.project != issue.ProjectID {
		return issuestore.DeletionState{}, false, issuestore.ErrIssueScopeChanged
	}
	if row.deletionState != "" {
		command, err := r.closure.issues.readIssueDeletion(ctx, row)
		return issuestore.DeletionState{ForceRequired: command.Force}, row.deletionState != issueDeletionComplete, err
	}
	state := issuestore.DeletionState{ForceRequired: row.executionLinks != 0 || issue.LatestTaskID != "" || issue.Status == "done"}
	switch {
	case issue.Clarification.Status == "analyzing":
		state.Block = &issuestore.DeletionBlock{Code: "clarifying", Reason: issuestore.ErrIssueBusy.Error()}
	case row.dispatchKey != "" || row.executionPending != 0:
		state.Block = &issuestore.DeletionBlock{Code: "issue_delete_busy", Reason: issuestore.ErrIssueBusy.Error()}
	case row.executionLinks == 0 && issue.LatestTaskID != "":
		state.Block = &issuestore.DeletionBlock{Code: "issue_delete_conflict", Reason: issuestore.ErrIssueDeletionUnverified.Error()}
	}
	return state, false, nil
}

func (r *issueExecutionDeletion) DeleteIssueStep(ctx context.Context, issueID, projectID string, actor issuestore.ClosureActor, force bool) (issuestore.DeletionStep, error) {
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	for range issueMutationAttempts {
		before, err := r.closure.authorize(ctx, projectID, actor)
		if err != nil {
			return issuestore.DeletionStep{}, err
		}
		row, found, err := r.closure.issues.issueRecord(ctx, issueID, issuePayload|issueImages|issueExecution|issueDispatch)
		if err != nil {
			return issuestore.DeletionStep{}, err
		}
		if !found || row.project == "" {
			return issuestore.DeletionStep{}, issuestore.ErrIssueNotFound
		}
		if row.project != projectID {
			return issuestore.DeletionStep{}, issuestore.ErrIssueScopeChanged
		}
		if row.deletionState == "" {
			applied, err := r.beginIssueDeletion(ctx, row, actor, force, before)
			if err != nil || applied {
				return issuestore.DeletionStep{}, err
			}
			continue
		}
		command, err := r.closure.issues.readIssueDeletion(ctx, row)
		if errors.Is(err, issuestore.ErrIssueEditStale) {
			continue
		}
		if err != nil {
			return issuestore.DeletionStep{}, err
		}
		if command.Force && !force {
			return issuestore.DeletionStep{}, issuestore.ErrIssueForceRequired
		}
		if command.Force != force {
			return issuestore.DeletionStep{}, issuestore.ErrIssueDeletionConflict
		}
		if command.State == issueDeletionComplete {
			return issuestore.DeletionStep{Done: true}, nil
		}
		return r.advanceIssueDeletion(ctx, row, command, actor, before)
	}
	return issuestore.DeletionStep{}, issuestore.ErrIssueEditStale
}

func (r *issueExecutionDeletion) beginIssueDeletion(ctx context.Context, row scyllaIssueRecord, actor issuestore.ClosureActor,
	force bool, before issueClosureGrant,
) (bool, error) {
	issue, err := row.issue()
	if err != nil {
		return false, err
	}
	if row.dispatchKey != "" || issue.Clarification.Status == "analyzing" {
		return false, issuestore.ErrIssueBusy
	}
	if row.executionPending != 0 {
		pending, err := r.closure.issues.pendingIssueExecution(ctx, row)
		if err != nil {
			return false, err
		}
		for _, link := range pending {
			if _, err := r.verifyIssueDeletionRun(ctx, link); err != nil {
				return false, err
			}
		}
		if err := r.confirmDeletionGrant(ctx, row, actor, before); err != nil {
			return false, err
		}
		return r.closure.issues.commitIssueClosure(ctx, row, issue, pending)
	}
	if row.executionLinks == 0 && issue.LatestTaskID != "" {
		return false, issuestore.ErrIssueDeletionUnverified
	}
	if row.executionLinks == 0 {
		if _, found, err := r.closure.issues.nextIssueDeletionLink(ctx, row, ""); err != nil || found {
			return false, errors.Join(issuestore.ErrIssueDeletionUnverified, err)
		}
	}
	if !force && (row.executionLinks != 0 || issue.Status == "done") {
		return false, issuestore.ErrIssueForceRequired
	}
	if issue.LatestTaskID != "" {
		link, found, err := r.closure.issues.readIssueExecutionLink(ctx, row.id, issueExecutionTaskKind, issue.LatestTaskID)
		if err != nil {
			return false, err
		}
		if !found || link.TaskID != issue.LatestTaskID || link.ProjectID != row.project {
			return false, issuestore.ErrIssueDeletionUnverified
		}
	}
	if _, err := decodeIssueImageManifest(row.images); err != nil {
		return false, issuestore.ErrIssueDeletionUnverified
	}
	op, err := gocql.RandomUUID()
	if err != nil {
		return false, err
	}
	command := issueDeletionCommand{ID: op, IssueID: row.id, ProjectID: row.project, ActorID: actor.ID, Force: force,
		State: issueDeletionAuditing, History: row.executionLinks, AcceptedMS: row.now.UnixMilli()}
	if command.History == 0 {
		if err := command.retireIssueContent(row); err != nil {
			return false, err
		}
	}
	if err := r.confirmDeletionGrant(ctx, row, actor, before); err != nil {
		return false, err
	}
	return r.closure.issues.writeIssueDeletion(ctx, row, command, false)
}

func (r *issueExecutionDeletion) confirmDeletionGrant(ctx context.Context, row scyllaIssueRecord, actor issuestore.ClosureActor, before issueClosureGrant) error {
	after, err := r.closure.authorize(ctx, row.project, actor)
	if err == nil && before != after {
		return issuestore.ErrIssueEditStale
	}
	return err
}

func (c *issueDeletionCommand) retireIssueContent(row scyllaIssueRecord) error {
	manifest, err := decodeIssueImageManifest(row.images)
	if err != nil {
		return issuestore.ErrIssueDeletionUnverified
	}
	c.State, c.Snapshot = issueDeletionRetiring, manifest.Snapshot
	return nil
}
