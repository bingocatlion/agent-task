// SPDX-License-Identifier: GPL-3.0-only

package engine

import (
	"context"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/issuestore"
	"agentflow/internal/repo"
	"agentflow/internal/runstore"
)

// UsesRelationalIssueDispatch checks both sides of the SQL admission boundary.
// Admission and lifecycle must consume the same Task reservation.
func (e *Engine) UsesRelationalIssueDispatch(runs *repo.RunsRepo) bool {
	return e.UsesRelationalRunLifecycle(runs) && !e.FixedRunnerRuntime() &&
		(e.admissionStore != nil || e.repo != nil) && e.admission() == runs
}

func (e *Engine) IssueDispatches() issuestore.Dispatches {
	if e == nil || !e.FixedRunnerRuntime() {
		return nil
	}
	store, _ := e.runLifecycle.(issuestore.Dispatches)
	return store
}

func (e *Engine) IssueClosure() issuestore.Closure {
	if e == nil || !e.FixedRunnerRuntime() {
		return nil
	}
	store, _ := e.runLifecycle.(issuestore.Closure)
	return store
}

func (e *Engine) IssueDeletion() issuestore.ExecutionDeletion {
	if e == nil || !e.FixedRunnerRuntime() {
		return nil
	}
	store, _ := e.runLifecycle.(issuestore.ExecutionDeletion)
	return store
}

// StartReservedIssueRun starts the ordinary same-database dispatch path. The
// SQL adapter commits the Run and consumes the reservation before publishing it.
func (e *Engine) StartReservedIssueRun(ctx context.Context, workflowID, input string, repositories []domain.RepositoryContext,
	target domain.TelemetryContext, generation int64,
) (domain.Run, error) {
	if e == nil {
		return domain.Run{}, apperr.New(apperr.Unavailable, "当前执行存储不支持同库派发提交")
	}
	runs, _ := e.runLifecycle.(*repo.RunsRepo)
	if !e.UsesRelationalIssueDispatch(runs) {
		return domain.Run{}, apperr.New(apperr.Unavailable, "当前执行存储不支持同库派发提交")
	}
	reservation := domain.Run{WorkflowID: workflowID, ExecutionContext: target, IssueDispatchGeneration: generation}
	if err := runs.CheckIssueDispatchRunReservation(ctx, reservation); err != nil {
		return domain.Run{}, err
	}
	return e.startWithRepositories(ctx, workflowID, input, repositories, target, nil, func(run *domain.Run) {
		run.IssueDispatchGeneration = generation
	})
}

// StartIssueDispatchedRun prepares the same frozen run as a normal dispatch.
// Its issue/task/run commit must succeed before any worker can start it.
func (e *Engine) StartIssueDispatchedRun(ctx context.Context, workflowID, input string, repositories []domain.RepositoryContext,
	target domain.TelemetryContext, command issuestore.DispatchCommand,
) (issuestore.DispatchResult, error) {
	store := e.IssueDispatches()
	if store == nil {
		return issuestore.DispatchResult{}, ErrFixedRunnerFeatureUnavailable
	}
	target.ProjectID, target.IssueID, target.TaskID = command.ProjectID, command.IssueID, command.TaskID(workflowID)
	var result issuestore.DispatchResult
	dispatch := dispatchedRunStart{request: runstore.Dispatch{
		ProjectID: command.ProjectID, DispatchKey: command.RunDispatchKey(), Fingerprint: command.Fingerprint,
	}}
	dispatch.commit = func(ctx context.Context, run domain.Run) (domain.Run, bool, error) {
		var err error
		result, err = store.CreateIssueDispatchedRun(ctx, command, run)
		return result.Run, result.Created, err
	}
	run, err := e.startWithRepositories(ctx, workflowID, input, repositories, target, &dispatch, nil)
	if err != nil {
		return issuestore.DispatchResult{}, err
	}
	result.Run = run
	return result, nil
}
