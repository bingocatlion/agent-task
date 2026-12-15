// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"cmp"
	"context"
	"errors"
	"math"
	"slices"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/issuestore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const (
	issueDeletionCommands = "execution_issue_deletions"
	issueDeletionRuns     = "execution_issue_deletion_runs"
)

var _ issuestore.ExecutionDeletion = (*FixedTargetLifecycle)(nil)

type issueDeletionCommand struct {
	IssueID     string    `bson:"_id"`
	ProjectID   string    `bson:"project_id"`
	ActorID     int64     `bson:"actor_id"`
	Force       bool      `bson:"force"`
	AcceptedAt  time.Time `bson:"accepted_at"`
	CompletedAt time.Time `bson:"completed_at,omitempty"`
}

type issueDeletionRunID struct {
	IssueID string `bson:"issue_id"`
	RunID   string `bson:"run_id"`
}

type issueDeletionRun struct {
	ID           issueDeletionRunID `bson:"_id"`
	RootID       string             `bson:"root_id"`
	ParentID     string             `bson:"parent_id"`
	RunnerID     string             `bson:"runner_id"`
	Depth        int                `bson:"depth"`
	Revision     int                `bson:"revision"`
	Generation   int                `bson:"generation"`
	Terminal     string             `bson:"terminal"`
	NeverStarted bool               `bson:"never_started,omitempty"`
	Removed      bool               `bson:"removed"`
	CleanupAt    time.Time          `bson:"cleanup_at,omitempty"`
}

func (r *FixedTargetLifecycle) IssueDeletionProjectID(ctx context.Context, issueID string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	var issue issueDoc
	opts := options.FindOne().SetProjection(bson.D{{Key: "project_id", Value: 1}})
	err := r.db.Collection(issueEntries).FindOne(ctx, idFilter(issueID), opts).Decode(&issue)
	if !errors.Is(err, mongo.ErrNoDocuments) {
		return issue.ProjectID, err
	}
	var command issueDeletionCommand
	err = r.db.Collection(issueDeletionCommands).FindOne(ctx, idFilter(issueID), opts).Decode(&command)
	if errors.Is(err, mongo.ErrNoDocuments) {
		err = issuestore.ErrIssueNotFound
	}
	return command.ProjectID, err
}

func (r *FixedTargetLifecycle) IssueDeletionState(ctx context.Context, issue domain.Issue) (issuestore.DeletionState, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	var state issuestore.DeletionState
	var command issueDeletionCommand
	err := r.db.Collection(issueDeletionCommands).FindOne(ctx, idFilter(issue.ID)).Decode(&command)
	if err == nil {
		if command.ProjectID != issue.ProjectID {
			return state, false, issuestore.ErrIssueScopeChanged
		}
		state.ForceRequired = command.Force
		return state, command.CompletedAt.IsZero(), nil
	}
	if !errors.Is(err, mongo.ErrNoDocuments) {
		return state, false, err
	}
	if issue.Clarification.Status == "analyzing" {
		state.Block = &issuestore.DeletionBlock{Code: "clarifying", Reason: "正在澄清，请先停止澄清后再删除"}
		return state, false, nil
	}
	history, err := r.issueHasDeletionHistory(ctx, issue)
	state.ForceRequired = history
	return state, false, err
}

func (r *RunsRepo) issueHasDeletionHistory(ctx context.Context, issue domain.Issue) (bool, error) {
	if issue.Status == "done" || issue.LatestTaskID != "" {
		return true, nil
	}
	opts := options.FindOne().SetProjection(bson.D{{Key: "_id", Value: 1}})
	err := r.db.Collection(issueDispatchReceipts).FindOne(ctx, bson.D{{Key: "_id.issue_id", Value: issue.ID}}, opts).Err()
	if !errors.Is(err, mongo.ErrNoDocuments) {
		return err == nil, err
	}
	if exists, err := hasImportedIssueDispatchDocument(ctx, r.db.Collection(issueDispatchTasks), bson.D{
		{Key: "issue_id", Value: issue.ID}, {Key: "project_id", Value: issue.ProjectID},
	}); exists || err != nil {
		return exists, err
	}
	err = r.db.Collection(runSnapshots).FindOne(ctx, bson.D{{Key: "access.issue_id", Value: issue.ID}}, opts).Err()
	if errors.Is(err, mongo.ErrNoDocuments) {
		return false, nil
	}
	return err == nil, err
}

func (r *FixedTargetLifecycle) DeleteIssueStep(ctx context.Context, issueID, projectID string, actor issuestore.ClosureActor, force bool) (issuestore.DeletionStep, error) {
	return transaction(ctx, r.db.Client(), func(ctx context.Context) (issuestore.DeletionStep, error) {
		var zero issuestore.DeletionStep
		issues := IssuesRepo{db: r.db}
		doc, err := issues.lockIssue(ctx, issueID)
		found := err == nil
		if !found && !errors.Is(err, mongo.ErrNoDocuments) {
			return zero, err
		}
		var command issueDeletionCommand
		lookup := r.db.Collection(issueDeletionCommands).FindOne(ctx, idFilter(issueID)).Decode(&command)
		if lookup != nil && !errors.Is(lookup, mongo.ErrNoDocuments) {
			return zero, lookup
		}
		if lookup == nil && command.ProjectID != projectID || found && doc.ProjectID != projectID {
			return zero, issuestore.ErrIssueScopeChanged
		}
		if !found && (lookup != nil || command.CompletedAt.IsZero()) {
			return zero, issuestore.ErrIssueNotFound
		}
		projects := ProjectsRepo{db: r.db}
		project, err := projects.lockProject(ctx, projectID, projectMembershipProjection())
		if errors.Is(err, mongo.ErrNoDocuments) || err == nil && (actor.ID <= 0 || !actor.PlatformAdmin && !project.membership().HasWritableMember(actor.ID)) {
			return zero, issuestore.ErrIssueEditForbidden
		}
		if err != nil {
			return zero, err
		}
		if lookup == nil {
			if command.Force && !force {
				return zero, issuestore.ErrIssueForceRequired
			}
			if command.Force != force {
				return zero, issuestore.ErrIssueDeletionConflict
			}
			if !found {
				return issuestore.DeletionStep{Done: true}, nil
			}
			if !doc.Deleting || !command.CompletedAt.IsZero() {
				return zero, issuestore.ErrIssueDeletionUnverified
			}
		} else {
			if doc.Deleting {
				return zero, issuestore.ErrIssueDeletionUnverified
			}
			command = issueDeletionCommand{IssueID: issueID, ProjectID: projectID, Force: force, ActorID: actor.ID, AcceptedAt: time.Now().UTC()}
			if err := r.beginIssueDeletion(ctx, doc, command); err != nil {
				return zero, err
			}
		}
		return r.advanceIssueDeletion(ctx, doc, command)
	})
}

func (r *RunsRepo) beginIssueDeletion(ctx context.Context, doc issueDoc, command issueDeletionCommand) error {
	issue, err := doc.issue()
	if err != nil {
		return err
	}
	var runs []domain.Run
	busy, err := r.checkIssueExecutionHistory(ctx, issue, func(run domain.Run) error {
		if run.ExecutionContext.ProjectID != issue.ProjectID || run.IsWorkspace() {
			return issuestore.ErrIssueDeletionUnverified
		}
		runs = append(runs, run)
		return nil
	})
	if err != nil {
		return err
	}
	if busy {
		return issuestore.ErrIssueBusy
	}
	history, err := r.issueHasDeletionHistory(ctx, issue)
	if err != nil {
		return err
	}
	if !command.Force && (history || len(runs) != 0) {
		return issuestore.ErrIssueForceRequired
	}
	byID := make(map[string]domain.Run, len(runs))
	for _, run := range runs {
		byID[run.ID] = run
	}
	// One stable lock order for concurrent writes. The manifest separately
	// records ancestry so physical cleanup removes children before roots.
	slices.SortFunc(runs, func(a, b domain.Run) int { return cmp.Compare(a.ID, b.ID) })
	for _, run := range runs {
		if err := r.fenceIssueDeletionRun(ctx, command, run, byID); err != nil {
			return err
		}
	}
	if _, err := r.db.Collection(issueDeletionCommands).InsertOne(ctx, command); err != nil {
		return err
	}
	_, err = r.db.Collection(issueEntries).UpdateOne(ctx, idFilter(command.IssueID), setFields(bson.D{{Key: "deleting", Value: true}}))
	return err
}

func (r *RunsRepo) fenceIssueDeletionRun(ctx context.Context, command issueDeletionCommand, run domain.Run, byID map[string]domain.Run) error {
	root, depth := run, 0
	for root.ExecutionContext.ParentRunID != "" {
		root = byID[root.ExecutionContext.ParentRunID]
		depth++
		if root.ID == "" || depth > maxSOPLineage {
			return issuestore.ErrIssueDeletionUnverified
		}
	}
	if root.ExecutionContext.WorkspaceRunID != "" && root.ExecutionContext.WorkspaceRunID != root.ID ||
		depth > 0 && run.ExecutionContext.WorkspaceRunID != root.ID || run.ExecutionContext.ExecutionRunnerID != root.ExecutionContext.ExecutionRunnerID {
		return issuestore.ErrIssueDeletionUnverified
	}
	var snapshot runSnapshot
	if err := r.lockRun(ctx, run.ID, nil, &snapshot); err != nil {
		return err
	}
	if snapshot.IssueDeletionID != "" || snapshot.LeaseState.Lease.Generation != run.Generation || !domain.TerminalRunStatus(snapshot.LeaseState.Status) || run.Generation == math.MaxInt {
		return issuestore.ErrIssueBusy
	}
	checkpoint, err := r.readWorkspaceCheckpoint(ctx, run.ID)
	if err != nil {
		return err
	}
	if checkpoint.leased(snapshot.LeaseState.LeaseReadAt) {
		return issuestore.ErrIssueBusy
	}
	neverStarted := depth == 0 && snapshot.AdmissionState == "unstarted" && run.Generation == 0 &&
		run.WorkspaceHost == "" && run.WorkspaceRoot == "" && checkpoint.RunID == ""
	if neverStarted {
		for _, node := range run.Nodes {
			if node != nil && node.Attempt != 0 {
				neverStarted = false
				break
			}
		}
		if neverStarted {
			err := r.db.Collection(runnerTasks).FindOne(ctx, bson.D{{Key: "run_id", Value: run.ID}},
				options.FindOne().SetProjection(bson.D{{Key: "_id", Value: 1}})).Err()
			if err != nil && !errors.Is(err, mongo.ErrNoDocuments) {
				return err
			}
			neverStarted = errors.Is(err, mongo.ErrNoDocuments)
		}
	}
	if depth == 0 && !neverStarted && (root.ExecutionContext.ExecutionRunnerID == "" || !root.ExecutionContext.ExecutionPinned ||
		root.ExecutionContext.ExecutionMode != domain.ExecutionModeRunner || !validFixedBucket(snapshot.AdmissionBucket)) {
		return issuestore.ErrIssueDeletionUnverified
	}
	member := issueDeletionRun{ID: issueDeletionRunID{IssueID: command.IssueID, RunID: run.ID}, RootID: root.ID,
		ParentID: run.ExecutionContext.ParentRunID, RunnerID: root.ExecutionContext.ExecutionRunnerID, Depth: depth,
		Revision: run.Revision, Generation: run.Generation + 1, Terminal: run.Status, NeverStarted: neverStarted}
	if _, err := r.db.Collection(issueDeletionRuns).InsertOne(ctx, member); err != nil {
		return err
	}
	return r.updateRunLease(ctx, idFilter(run.ID), setFields(bson.D{
		{Key: "issue_deletion_id", Value: command.IssueID}, {Key: "lease", Value: persistedLease{Generation: member.Generation}},
	}))
}
