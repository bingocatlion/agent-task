// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"
	"slices"
	"strings"
	"time"

	"agentflow/internal/analyticsreport"
	"agentflow/internal/domain"

	"github.com/gocql/gocql"
)

func (r *BusinessNativeIssueEvidenceRepo) readBusinessNativeAttempt(ctx context.Context, link issueExecutionLink) (businessNativeAttemptRead, error) {
	var out businessNativeAttemptRead
	address, err := commandAddress(link.RunID)
	if err != nil {
		return out, errors.Join(errBusinessNativeIssueUnavailable, err)
	}
	command, err := r.runs.readCommand(ctx, address)
	if err != nil {
		return out, errors.Join(errBusinessNativeIssueUnavailable, err)
	}
	run := command.run
	if issueExecutionLinkFor(command) != link || !issueRunKeyPattern.MatchString(link.DispatchKey) {
		return out, errBusinessNativeIssueUnavailable
	}
	if err := r.runs.requireIssueDispatchPublication(ctx, run); err != nil {
		return out, errors.Join(errBusinessNativeIssueUnavailable, err)
	}
	return r.readSettledBusinessNativeAttempt(ctx, command)
}

func validBusinessNativeTerminalRun(command runCommand) bool {
	run := command.run
	return command.state == commandActive && command.mySQLOrigin == nil &&
		!run.IsWorkspace() && run.ExecutionContext.ParentRunID == "" && !run.ExecutionContext.IsEvolutionReplay() &&
		domain.TerminalRunStatus(run.Status) && fixedRunDrained(command) && run.OwnerInstanceID == "" && run.LeaseUntil.IsZero()
}

func (r *BusinessNativeIssueEvidenceRepo) readSettledBusinessNativeAttempt(ctx context.Context, command runCommand) (businessNativeAttemptRead, error) {
	var out businessNativeAttemptRead
	if !validBusinessNativeTerminalRun(command) || command.fixedAdmission == nil || command.fixedAdmission.Settled == nil {
		return out, errBusinessNativeIssueUnavailable
	}
	run := command.run
	settled := *command.fixedAdmission.Settled
	if err := r.verifyBusinessNativeQueue(ctx, settled); err != nil {
		return out, err
	}
	proofs, err := businessNativeTaskProofs(command)
	if err != nil {
		return out, err
	}
	tasks, err := r.readBusinessNativeTasks(ctx, run.ID, proofs)
	if err != nil {
		return out, err
	}
	projection, err := projectBusinessNativeRun(run, command.serverNow)
	if err != nil {
		return out, err
	}
	out = businessNativeAttemptRead{address: command.address, operation: command.operation, settled: settled, proofs: proofs, attempt: BusinessNativeIssueAttempt{
		Run: projection, RunVersion: command.version, SettlementVersion: settled.Version, SettlementStatus: settled.State,
		RunnerTasks: make([]BusinessNativeRunnerTask, 0, len(tasks)),
	}}
	for _, row := range tasks {
		out.attempt.RunnerTasks = append(out.attempt.RunnerTasks, BusinessNativeRunnerTask{ID: row.id, NodeID: row.node,
			Status: row.status, Attempt: row.attempt, Version: row.version})
	}
	slices.SortFunc(out.attempt.RunnerTasks, func(a, b BusinessNativeRunnerTask) int { return strings.Compare(a.ID, b.ID) })
	return out, nil
}

func (r *BusinessNativeIssueEvidenceRepo) verifyBusinessNativeQueue(ctx context.Context, settled FixedAdmissionTicket) error {
	operation, found, err := r.queue.ReadOperation(ctx, settled.RunnerID, settled.OperationID)
	if err != nil || !found || operation != settled {
		return errors.Join(errBusinessNativeIssueUnavailable, err)
	}
	ticket, found, err := r.queue.ReadTicket(ctx, settled.RunnerID, settled.RunID)
	if err != nil || !found || ticket != settled {
		return errors.Join(errBusinessNativeIssueUnavailable, err)
	}
	return nil
}

type businessNativeTaskProof struct {
	id, runner, node string
	version          int64
	operation        gocql.UUID
	script           *fixedNativeScriptResult
	cleanup          *fixedNativeCleanupReceipt
}

func (proof businessNativeTaskProof) matches(runID string, row scyllaTaskRow) bool {
	if row.id != proof.id || row.runner != proof.runner || row.run != runID || row.node != proof.node ||
		row.version != proof.version || row.operation != proof.operation || !row.terminal() || row.leaseExpired ||
		row.owner != "" || row.lease != 0 || row.completed <= 0 {
		return false
	}
	if proof.script != nil {
		return row.attempt == proof.script.RunnerAttempt && row.eventCursor == proof.script.EventCursor && !proof.script.RunnerLeaseExpired
	}
	return proof.cleanup != nil && row.status == domain.RunnerTaskSuccess && row.completed == proof.cleanup.CompletedMS
}

func businessNativeTaskProofs(command runCommand) ([]businessNativeTaskProof, error) {
	var proofs []businessNativeTaskProof
	if command.nativeScript == nil {
		if command.fixedAdmission.Held != nil || command.run.Generation != 0 || command.run.Status == "succeeded" || command.workspaceCleanup != nil {
			return nil, errBusinessNativeIssueUnavailable
		}
		return proofs, nil
	}
	var collect func(fixedNativeScriptEvidence) error
	collect = func(script fixedNativeScriptEvidence) error {
		for _, prior := range script.Prior {
			if err := collect(prior); err != nil {
				return err
			}
		}
		for _, rework := range script.Reworks {
			if err := collect(rework.Script); err != nil {
				return err
			}
		}
		result := script.Result
		if result == nil || script.RunnerID != command.fixedAdmission.RunnerID {
			return errBusinessNativeIssueUnavailable
		}
		proofs = append(proofs, businessNativeTaskProof{id: script.TaskID, runner: script.RunnerID, node: script.NodeID,
			version: result.TaskVersion, operation: result.TaskOperation, script: result})
		return nil
	}
	if err := collect(*command.nativeScript); err != nil {
		return nil, err
	}
	if cleanup := command.workspaceCleanup; cleanup != nil {
		if cleanup.Receipt == nil || !cleanup.authorizesReleased(*command.fixedAdmission.Settled) {
			return nil, errBusinessNativeIssueUnavailable
		}
		proofs = append(proofs, businessNativeTaskProof{id: cleanup.TaskID, runner: cleanup.Held.RunnerID,
			version: cleanup.Receipt.TaskVersion, operation: cleanup.Receipt.TaskOperation, cleanup: cleanup.Receipt})
	}
	return proofs, nil
}

func (r *BusinessNativeIssueEvidenceRepo) readBusinessNativeTasks(ctx context.Context, runID string, proofs []businessNativeTaskProof) (map[string]scyllaTaskRow, error) {
	tasks := make(map[string]scyllaTaskRow, len(proofs))
	for _, proof := range proofs {
		if _, duplicate := tasks[proof.id]; duplicate {
			return nil, errBusinessNativeIssueUnavailable
		}
		row, err := r.tasks.readTask(ctx, proof.id, false)
		if err != nil || !proof.matches(runID, row) {
			return nil, errors.Join(errBusinessNativeIssueUnavailable, err)
		}
		tasks[row.id] = row
	}
	// The by-run index is independent of the proof set. It must rediscover
	// every proved task and must not silently omit unexplained Runner work.
	seen := make(map[string]struct{}, len(tasks))
	if err := r.tasks.walkRunTasks(ctx, runID, func(row scyllaTaskRow) (bool, error) {
		expected, found := tasks[row.id]
		if _, duplicate := seen[row.id]; duplicate || !found || row.version != expected.version || row.operation != expected.operation {
			return true, errBusinessNativeIssueUnavailable
		}
		seen[row.id] = struct{}{}
		return false, nil
	}); err != nil || len(seen) != len(tasks) {
		return nil, errors.Join(errBusinessNativeIssueUnavailable, err)
	}
	return tasks, nil
}

func (r *BusinessNativeIssueEvidenceRepo) revalidateBusinessNativeAttempt(ctx context.Context, before businessNativeAttemptRead) error {
	current, err := r.runs.readCommandView(ctx, before.address, false)
	if err != nil || current.state != commandActive || current.version != before.attempt.RunVersion || current.operation != before.operation {
		return errors.Join(errBusinessNativeIssueUnavailable, err)
	}
	if err := r.runs.requireIssueDispatchPublication(ctx, before.attempt.Run); err != nil {
		return errors.Join(errBusinessNativeIssueUnavailable, err)
	}
	if err := r.verifyBusinessNativeQueue(ctx, before.settled); err != nil {
		return err
	}
	// Check the index again as well as the known task authorities. An
	// unexplained or missing task invalidates the settled projection.
	_, err = r.readBusinessNativeTasks(ctx, before.attempt.Run.ID, before.proofs)
	return err
}

func projectBusinessNativeRun(run domain.Run, now time.Time) (domain.Run, error) {
	if _, dated := runCreatedAtNS(run); !dated || run.UpdatedAt.Before(run.CreatedAt) {
		return domain.Run{}, errBusinessNativeIssueUnavailable
	}
	wf, target := run.WorkflowSnapshot, run.ExecutionContext
	metricWorkflow := analyticsreport.MetricWorkflow(wf)
	metricWorkflow.ProjectID, metricWorkflow.Status = wf.ProjectID, wf.Status
	metricWorkflow.Version, metricWorkflow.Revision, metricWorkflow.PublishedRevision = wf.Version, wf.Revision, wf.PublishedRevision
	projected := domain.Run{ID: run.ID, Status: run.Status, WorkflowID: run.WorkflowID, Revision: run.Revision, Generation: run.Generation,
		CreatedAt: run.CreatedAt, UpdatedAt: run.UpdatedAt, Usage: run.Usage, ToolCalls: run.ToolCalls,
		ArtifactCount: max(len(run.Artifacts), run.ArtifactCount), WorkflowSnapshot: metricWorkflow,
		ExecutionContext: domain.TelemetryContext{RunID: target.RunID, ProjectID: target.ProjectID, IssueID: target.IssueID, TaskID: target.TaskID,
			ExecutionRunnerID: target.ExecutionRunnerID, ExecutionMode: target.ExecutionMode, ExecutionPool: target.ExecutionPool,
			ResponsibleUserID: target.ResponsibleUserID}, Nodes: make(map[string]*domain.NodeRun, len(run.Nodes))}
	for id, node := range run.Nodes {
		if node == nil || node.NodeID != id || node.ChildRunID != "" {
			return domain.Run{}, errBusinessNativeIssueUnavailable
		}
		projected.Nodes[id] = &domain.NodeRun{NodeID: id, Status: node.Status, Attempt: node.Attempt, ReworkCount: node.ReworkCount,
			Provider: node.Provider, Model: node.Model, Usage: node.Usage, ToolCalls: node.ToolCalls,
			StartedAt: node.StartedAt, FinishedAt: node.FinishedAt}
	}
	for _, event := range run.Events {
		if event.ID == "" || event.RunID != run.ID || event.Type == "" || event.Timestamp.IsZero() {
			return domain.Run{}, errBusinessNativeIssueUnavailable
		}
		event.Message = ""
		projected.Events = append(projected.Events, event)
	}
	for _, repo := range run.RepositoryContexts() {
		projected.Repositories = append(projected.Repositories, domain.RepositoryContext{
			RepositoryID: repo.RepositoryID, GongfengProjectID: repo.GongfengProjectID, AlignOnly: repo.AlignOnly,
		})
	}
	timing := domain.ComputeRunTiming(projected, projected.Events, now)
	projected.Timing = &timing
	return projected, nil
}
