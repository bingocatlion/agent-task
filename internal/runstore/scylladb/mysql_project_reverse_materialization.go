// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"database/sql"
	"errors"
	"maps"
	"slices"

	"agentflow/internal/executionstorage"
	"agentflow/internal/repo"
)

func MaterializeScyllaMySQLRunnerHistory(ctx context.Context, db *sql.DB, intent executionstorage.ScyllaMySQLReverseCandidateIntent,
	verifiedStage string, staging bool, source executionstorage.ScyllaMySQLReverseCandidateSource,
) (executionstorage.ScyllaMySQLReconciliationReceipt, error) {
	return executionstorage.ReconcileScyllaMySQLCandidate(ctx, db, intent, verifiedStage,
		func(ctx context.Context, tx *sql.Tx, stage executionstorage.ScyllaMySQLReverseCandidateReceipt,
			native []executionstorage.ScyllaMySQLNativeRow,
		) (executionstorage.ScyllaMySQLReconciliationHistory, error) {
			plan, archive, err := inspectScyllaMySQLReconciliation(ctx, tx, stage, native, verifiedStage)
			if err != nil {
				return executionstorage.ScyllaMySQLReconciliationHistory{}, err
			}
			return projectScyllaMySQLRunnerHistory(plan, archive)
		}, staging, source)
}

func projectScyllaMySQLRunnerHistory(plan ScyllaMySQLReconciliationPlan, archive scyllaReconciliationEvidence) (executionstorage.ScyllaMySQLReconciliationHistory, error) {
	var result executionstorage.ScyllaMySQLReconciliationHistory
	if plan.RejectedCheckpoints != 0 || plan.CurrentCheckpoints != 0 {
		return result, errReverseCheckpointMaterialization
	}
	// This operation writes only Runner history. The verified stage binds
	// both the exact Run archive and its SQL projection.
	if len(plan.RunTimePrecisionGaps) != 0 && plan.Source.Format != executionstorage.ScyllaMySQLReverseNativeIssueFormat &&
		!archive.exactCancellationProjection(plan) {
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
