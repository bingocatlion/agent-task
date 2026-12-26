// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"database/sql"
	"errors"
	"maps"
	"slices"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/repo"
)

func MaterializeScyllaMySQLRunnerHistory(ctx context.Context, db *sql.DB, intent executionstorage.ScyllaMySQLReverseCandidateIntent,
	verifiedStage string, staging bool, source executionstorage.ScyllaMySQLReverseCandidateSource,
) (executionstorage.ScyllaMySQLReconciliationReceipt, error) {
	return reconcileRunnerHistory(ctx, db, intent, verifiedStage, staging, source, nil)
}

func reconcileRunnerHistory(ctx context.Context, db *sql.DB, intent executionstorage.ScyllaMySQLReverseCandidateIntent,
	verifiedStage string, staging bool, source executionstorage.ScyllaMySQLReverseCandidateSource, selection *checkpointSelection,
) (executionstorage.ScyllaMySQLReconciliationReceipt, error) {
	return executionstorage.ReconcileScyllaMySQLCandidate(ctx, db, intent, verifiedStage,
		func(ctx context.Context, tx *sql.Tx, stage executionstorage.ScyllaMySQLReverseCandidateReceipt,
			native []executionstorage.ScyllaMySQLNativeRow,
		) (executionstorage.ScyllaMySQLReconciliationHistory, error) {
			plan, archive, err := inspectScyllaMySQLReconciliation(ctx, tx, stage, native, verifiedStage)
			if err != nil {
				return executionstorage.ScyllaMySQLReconciliationHistory{}, err
			}
			projection, err := projectScyllaMySQLRunnerHistory(plan, archive)
			if err == nil && !staging && (plan.CurrentCheckpoints > 0 || selection != nil) {
				projection.ReadVerified = func(digest string) error {
					return archive.readCurrentCheckpoints(ctx, tx, digest, selection)
				}
			}
			return projection, err
		}, staging, source)
}

func projectScyllaMySQLRunnerHistory(plan ScyllaMySQLReconciliationPlan, archive scyllaReconciliationEvidence) (executionstorage.ScyllaMySQLReconciliationHistory, error) {
	var result executionstorage.ScyllaMySQLReconciliationHistory
	if plan.RejectedCheckpoints != archive.checkpoints.rejected || plan.CurrentCheckpoints != archive.checkpoints.current || len(archive.checkpoints.bodies) != plan.RejectedCheckpoints+plan.CurrentCheckpoints {
		return result, errReverseCheckpointMaterialization
	}
	// The verified stage binds both the exact Run archive and its SQL projection.
	if len(plan.RunTimePrecisionGaps) != 0 && plan.Source.Format != executionstorage.ScyllaMySQLReverseNativeIssueFormat &&
		!executionstorage.IsScyllaMySQLReverseReportFormat(plan.Source.Format) &&
		!archive.exactCancellationProjection(plan) && !archive.exactCheckpointProjection(plan) &&
		!archive.exactSettledProjection(plan) {
		return result, errors.New("ScyllaDB reconciliation cannot represent the authoritative Run timestamps exactly in MySQL")
	}
	if len(plan.NarrowTargetColumns) != 0 || plan.RunnerEventDataOverflow != 0 {
		return result, errors.New("ScyllaDB reconciliation cannot represent the exact Runner identities or event text in MySQL")
	}
	result.PlanSHA256, result.RetiredRunnerSessions = plan.PlanSHA256, plan.RunnerSessionsToRetire
	for _, id := range slices.Sorted(maps.Keys(archive.runners)) {
		row, err := repo.ProjectScyllaMySQLDormantRunner(archive.runners[id])
		if err != nil {
			return result, err
		}
		result.Rows = append(result.Rows, row)
	}
	for _, id := range slices.Sorted(maps.Keys(archive.tasks)) {
		task, err := archive.tasks[id].task()
		if err != nil {
			return result, err
		}
		row, err := repo.ProjectScyllaMySQLTerminalTask(task)
		if err != nil {
			return result, err
		}
		result.Rows = append(result.Rows, row)
		for _, event := range archive.events[id] {
			row, err := repo.ProjectScyllaMySQLRunnerEvent(id, event)
			if err != nil {
				return result, err
			}
			result.Rows = append(result.Rows, row)
		}
	}
	if len(result.Rows) != plan.DormantRunners+plan.TerminalRunnerTasks+plan.RunnerEvents {
		return result, errors.New("ScyllaDB reconciliation could not materialize the complete proved Runner history")
	}
	if len(archive.checkpoints.bodies) != 0 {
		rows, err := archive.checkpointRows()
		if err != nil {
			return executionstorage.ScyllaMySQLReconciliationHistory{}, err
		}
		result.Rows = append(result.Rows, rows...)
	}
	return result, nil
}

// exactCancellationProjection is only called after bindRunnerEvidence and
// verifyScyllaReconciliationSQL. The latter checks each SQL instant against
// its archived counterpart. Reproduce the complete DATETIME(6) difference
// report from the v1 no-workspace releases, excluding all other histories.
func (e scyllaReconciliationEvidence) exactCancellationProjection(plan ScyllaMySQLReconciliationPlan) bool {
	n := len(e.runs)
	if plan.Source.Format != 0 || n == 0 || n != plan.NeverLeasedCancellations || n != plan.TerminalRunnerTasks ||
		n != plan.ReleasedQueueTickets || n != len(e.tasks) || n != len(plan.TerminalRunIDs) || plan.NativeCleanupReceipts != 0 || plan.RunnerEvents != 0 || len(e.events) != 0 {
		return false
	}
	codec := scyllaReverseCodec{projection: make(map[string]int)}
	for id, item := range e.runs {
		run := item.run
		if item.neverLeased == nil || *item.neverLeased != e.tickets[id] || item.issue != nil || item.cleanup.Receipt != nil ||
			!e.tasks[item.script.TaskID].neverLeasedCancellation() || run.Status != "cancelled" || !run.WorkspaceCleanedAt.IsZero() {
			return false
		}
		codec.date("runs.created_at", run.CreatedAt)
		codec.date("runs.updated_at", run.UpdatedAt)
		codec.date("runs.queue_entered_at", run.QueueEnteredAt)
		codec.date("run_dispatch_keys.created_at", run.CreatedAt)
		for _, event := range run.Events {
			codec.date("run_events.ts", event.Timestamp)
		}
	}
	return maps.Equal(codec.projection, plan.RunTimePrecisionGaps)
}

// The format-one stage already binds the full SQL snapshot and raw native
// evidence. Accept DATETIME(6) projections for cleaned-up single-attempt
// Runs and independently verified Shell chains when differences match it.
func (e scyllaReconciliationEvidence) exactSettledProjection(plan ScyllaMySQLReconciliationPlan) bool {
	if plan.Source.Format != 0 || len(e.runs) == 0 || plan.RejectedCheckpoints+plan.CurrentCheckpoints != 0 ||
		plan.NeverLeasedCancellations != 0 || plan.NativeCleanupReceipts != len(e.runs) {
		return false
	}
	codec := scyllaReverseCodec{projection: make(map[string]int)}
	var approvals int
	for _, item := range e.runs {
		if item.issue != nil || item.run.Status != "succeeded" || item.run.WorkspaceCleanedAt.IsZero() ||
			item.cleanup.Receipt == nil ||
			item.script.Result == nil || item.script.Result.RunnerAttempt < 1 ||
			len(item.script.Reworks) != 0 {
			return false
		}
		if isChainTask(item.script.TaskID) {
			if len(item.spans) < 2 || len(item.spans) != len(item.script.Prior)+1 {
				return false
			}
		} else if len(item.spans) != 1 || item.approval == nil || item.approval.Decision == nil {
			return false
		}
		approvals += len(reverseChainApprovals(item.script, item.approval))
		codec.recordReconciliationRunTimes(item.run)
	}
	return approvals == plan.NodeApprovals && maps.Equal(codec.projection, plan.RunTimePrecisionGaps)
}

func (codec *scyllaReverseCodec) recordReconciliationRunTimes(run domain.Run) {
	codec.date("runs.created_at", run.CreatedAt)
	codec.date("runs.updated_at", run.UpdatedAt)
	codec.date("runs.queue_entered_at", run.QueueEnteredAt)
	codec.date("runs.workspace_cleaned_at", run.WorkspaceCleanedAt)
	codec.date("run_dispatch_keys.created_at", run.CreatedAt)
	for _, event := range run.Events {
		codec.date("run_events.ts", event.Timestamp)
	}
	for _, artifact := range run.Artifacts {
		codec.date("run_artifacts.created_at", artifact.CreatedAt)
	}
}

// exactCheckpointProjection admits only differences reconstructed from the
// authenticated terminal Runs with reconciled SQL 060 archives. The original
// nanoseconds remain in the native archive, and SQL readback has already
// matched every projected instant and the ordered audit event payload.
func (e scyllaReconciliationEvidence) exactCheckpointProjection(plan ScyllaMySQLReconciliationPlan) bool {
	if plan.Source.Format != 0 || plan.RejectedCheckpoints <= 0 || plan.CurrentCheckpoints <= 0 {
		return false
	}
	current := make(map[string]bool)
	for _, body := range e.checkpoints.bodies {
		if body.current {
			current[body.runID] = true
		}
	}
	projected := make(map[string]int)
	for id, item := range e.runs {
		codec := scyllaReverseCodec{projection: make(map[string]int)}
		codec.recordReconciliationRunTimes(item.run)
		if len(codec.projection) != 0 && (!e.checkpoints.runs[id] || !current[id] || item.approval == nil || item.cleanup.Receipt == nil) {
			return false
		}
		for field, count := range codec.projection {
			projected[field] += count
		}
	}
	return maps.Equal(projected, plan.RunTimePrecisionGaps)
}

// Only the current, approved attempt has a pointer. These rows have no
// runtime lease, path or idle deadline. SQL workspace garbage collection
// and the ordinary lease CAS touch a different set of tables.
func (e scyllaReconciliationEvidence) checkpointRows() ([]executionstorage.MySQLReverseStageRow, error) {
	var rows []executionstorage.MySQLReverseStageRow
	appendRow := func(table string, cells map[string]any) error {
		row, err := executionstorage.NewScyllaMySQLCheckpointRow(table, cells)
		if err == nil {
			rows = append(rows, row)
		}
		return err
	}
	var current, rejected int
	for id, b := range e.checkpoints.bodies {
		item, ok := e.runs[b.runID]
		c := b.evidence
		runner, known := e.runners[item.script.RunnerID]
		if !ok || !known || runner.OwnerUserID <= 0 || id != c.ID || c.Archive == nil || *c.Archive != b.archive ||
			b.attempt < 1 || b.attempt > item.script.nodeAttempt() || b.current != (b.attempt == item.script.nodeAttempt()) ||
			!b.marker || len(b.chunks) == 0 || b.actor <= 0 || b.decided < c.SavedMS {
			return nil, errReverseCheckpointMaterialization
		}
		disposition := "rejected"
		if b.current {
			if item.approval == nil || item.approval.Decision == nil || item.approval.TaskID != c.TaskID || item.approval.Source != c.Source ||
				item.approval.Decision.Decided != b.decided || item.approval.Decision.Approver.UserID != b.actor {
				return nil, errReverseCheckpointMaterialization
			}
			disposition = "approved"
			current++
			if err := appendRow(executionstorage.ScyllaCheckpointCurrent, map[string]any{
				"run_id": b.runID, "node_attempt": int64(b.attempt), "checkpoint_id": id.String(), "generation": c.Generation,
			}); err != nil {
				return nil, err
			}
		} else {
			prior := item.script.Reworks[b.attempt-1]
			if prior.Checkpoint == nil || !sameNativeCheckpointWrite(*prior.Checkpoint, c) || prior.Decision.DecidedMS != b.decided || prior.Decision.UserID != b.actor {
				return nil, errReverseCheckpointMaterialization
			}
			rejected++
		}
		if err := appendRow(executionstorage.ScyllaCheckpointHistory, map[string]any{
			"run_id": b.runID, "node_attempt": int64(b.attempt), "project_id": item.run.ExecutionContext.ProjectID, "responsible_user_id": item.run.ExecutionContext.ResponsibleUserID,
			"runner_id": runner.ID, "runner_owner_id": runner.OwnerUserID, "task_id": c.TaskID, "runner_attempt": int64(c.Source.RunnerAttempt),
			"task_version": c.Source.TaskVersion, "task_operation": c.Source.TaskOperation.String(), "worker_generation": int64(c.Source.Generation),
			"workspace_identity": c.WorkspaceIdentity, "checkpoint_id": id.String(), "generation": c.Generation, "saved_ms": c.SavedMS,
			"decision_user_id": b.actor, "decided_ms": b.decided, "disposition": disposition,
			"archive_bytes": b.archive.Size, "archive_chunks": int64(len(b.chunks)), "sha256": b.archive.SHA256,
		}); err != nil {
			return nil, err
		}
		for index, data := range b.chunks {
			if err := appendRow(executionstorage.ScyllaCheckpointChunks, map[string]any{
				"checkpoint_id": id.String(), "chunk_index": int64(index), "bucket": int64(index / checkpointArchiveChunksPerBucket),
				"sha256": artifactDigest(data), "chunk_data": data,
			}); err != nil {
				return nil, err
			}
		}
	}
	if current != e.checkpoints.current || rejected != e.checkpoints.rejected || rejected == 0 {
		return nil, errReverseCheckpointMaterialization
	}
	return rows, nil
}
