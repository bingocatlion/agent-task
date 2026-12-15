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
	// The verified v3 stage pins the exact Run archive and the SQL projection.
	// This operation writes only Runner history.
	if len(plan.RunTimePrecisionGaps) != 0 && plan.Source.Format != executionstorage.ScyllaMySQLReverseNativeIssueFormat {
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
