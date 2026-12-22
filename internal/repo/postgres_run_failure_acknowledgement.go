// SPDX-License-Identifier: GPL-3.0-only

package repo

import (
	"context"
	"database/sql"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"gorm.io/gorm"
)

func (r *RunsRepo) PostgresFailureAcknowledgementsAvailable() bool {
	return r.postgresFailureAcknowledgements
}

const postgresFailureMarker = `SELECT COALESCE(failure_id, '') AS id, execution_generation AS generation
	FROM mantis_execution.execution_run_failure_episodes WHERE run_id = ?`
const postgresLockFailureMarker = `SELECT COALESCE(id, '') AS id, generation
	FROM mantis_execution.execution_lock_run_failure_episode(?)`
const postgresFailureOrigin = `SELECT node_id, status, COALESCE(attempt,0) AS attempt,
	COALESCE(rework.n, 0) AS rework_count,
	COALESCE(attempt, 0) >= 0 AND rework.n IS NOT NULL AS current_attempt
	FROM mantis_execution.run_nodes
	CROSS JOIN LATERAL (SELECT ` + postgresInboxRework + ` AS n) rework
	WHERE run_id COLLATE "C" = ? AND status = 'failed' ORDER BY node_id COLLATE "C" LIMIT 1`

func readPostgresFailure(tx *gorm.DB, row sqliteInboxHeader) (runFailureEpisode, sqliteInboxNode, error) {
	return readPostgresFailureWithMarker(tx, row, postgresFailureMarker)
}

func readPostgresFailureWithMarker(tx *gorm.DB, row sqliteInboxHeader, marker string) (runFailureEpisode, sqliteInboxNode, error) {
	var episode runFailureEpisode
	var node sqliteInboxNode
	if err := tx.Raw(marker, row.ID).Scan(&episode).Error; err != nil {
		return episode, node, err
	}
	if episode.ID == "" || episode.Generation != row.Generation {
		return episode, node, ErrPostgresActionInboxUnavailable
	}
	if err := tx.Raw(postgresFailureOrigin, row.ID).Scan(&node).Error; err != nil {
		return episode, node, err
	}
	// Historical rows with unusable attempt metadata still open in Run detail.
	if row.Revision < 0 || row.Generation < 0 || (node.NodeID != "" && !node.CurrentAttempt) {
		episode.ID = ""
	}
	return episode, node, nil
}

func readPostgresFailureReceipt(tx *gorm.DB, key runFailureKey) (*runstore.RunFailureReceipt, error) {
	var row struct{ AcknowledgedAt time.Time }
	const query = `SELECT acknowledged_at FROM mantis_execution.execution_run_failure_acknowledgements
		WHERE project_id = ? AND run_id = ? AND failure_id = ? AND node_id = ? AND node_attempt = ? AND rework_count = ?`
	if err := tx.Raw(query, key.args()...).Scan(&row).Error; err != nil || row.AcknowledgedAt.IsZero() {
		return nil, err
	}
	return &runstore.RunFailureReceipt{FailureID: key.failureID, AcknowledgedAt: row.AcknowledgedAt.UTC()}, nil
}

func (r *RunsRepo) AcknowledgePostgresRunFailure(ctx context.Context, id string, actor domain.User,
	want runstore.RunFailureAcknowledgement,
) (runstore.RunFailureReceipt, error) {
	var receipt runstore.RunFailureReceipt
	if !r.PostgresFailureAcknowledgementsAvailable() {
		return receipt, ErrPostgresActionInboxUnavailable
	}
	if id == "" || !want.Valid() {
		return receipt, runstore.ErrRunFailureInvalid
	}
	err := r.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var enabled bool
		if err := tx.Raw("SELECT mantis_execution.execution_migration_runtime_allowed()").Scan(&enabled).Error; err != nil {
			return err
		}
		if !enabled {
			return ErrPostgresActionInboxUnavailable
		}
		// Project updates lock the project before editing its roster or Issues.
		var projectID string
		if err := tx.Raw("SELECT id FROM mantis_execution.projects WHERE id = ? FOR SHARE", want.ProjectID).
			Scan(&projectID).Error; err != nil {
			return err
		}
		if projectID == "" {
			return runstore.ErrRunFailureForbidden
		}
		scope, err := r.lockPostgresFailureScope(tx, id)
		if err != nil {
			return err
		}
		if scope.ID == "" {
			return runstore.ErrRunFailureNotFound
		}
		access := scope.access()
		if access.ProjectID != projectID || access.PersonalWorkspace || scope.Kind == domain.RunKindWorkspace {
			return runstore.ErrRunFailureForbidden
		}
		allowed, err := lockPostgresFailureWriter(tx, projectID, actor)
		if err != nil {
			return err
		}
		if !allowed {
			return runstore.ErrRunFailureForbidden
		}
		row, err := readRelationalInboxHeader(tx, postgresInboxRunHeader, id)
		if err != nil {
			return err
		}
		if row.Status != "failed" || row.Mode == "group" ||
			row.Purpose == domain.RunPurposeEvolutionReplay || row.Generation != *want.ExecutionGeneration {
			return runstore.ErrRunFailureStale
		}
		scan := sqliteInboxScan{tx: tx, projectID: projectID}
		attached, err := scan.attachedUsing(row, func(parentID string) (runAccessRow, error) {
			return r.lockPostgresFailureScope(tx, parentID)
		}, postgresInboxParentLink+" FOR SHARE OF n")
		if err != nil {
			return err
		}
		if !attached {
			return runstore.ErrRunFailureStale
		}
		// Run status changes lock the Run before its marker. Failed-node
		// changes lock the marker before their transaction can commit.
		// Read the failed node after locking the marker without locking the
		// node itself, which could invert the trigger writer's lock order.
		failure, node, err := readPostgresFailureWithMarker(tx, row, postgresLockFailureMarker)
		if err != nil {
			return err
		}
		if failure.ID != want.FailureID || node.NodeID != want.NodeID ||
			(node.NodeID != "" && *node.expectation() != *want.Expected) {
			return runstore.ErrRunFailureStale
		}
		key := runFailureKey{projectID: projectID, runID: id, failureID: failure.ID, node: node}
		prior, err := readPostgresFailureReceipt(tx, key)
		if err != nil {
			return err
		}
		if prior != nil {
			receipt = *prior
			return nil
		}
		if row.Revision != *want.RunRevision {
			return runstore.ErrRunFailureStale
		}
		var stored struct{ AcknowledgedAt time.Time }
		const insert = `INSERT INTO mantis_execution.execution_run_failure_acknowledgements
			(project_id, run_id, failure_id, node_id, node_attempt, rework_count, actor_id, execution_generation, run_revision, acknowledged_at)
			SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, clock_timestamp()
			WHERE mantis_execution.execution_migration_runtime_allowed() RETURNING acknowledged_at`
		if err := tx.Raw(insert, append(key.args(), actor.ID, row.Generation, row.Revision)...).Scan(&stored).Error; err != nil {
			return err
		}
		if stored.AcknowledgedAt.IsZero() {
			return ErrPostgresActionInboxUnavailable
		}
		receipt = runstore.RunFailureReceipt{FailureID: failure.ID, AcknowledgedAt: stored.AcknowledgedAt.UTC()}
		return nil
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return runstore.RunFailureReceipt{}, err
	}
	return receipt, nil
}

func (r *RunsRepo) lockPostgresFailureScope(tx *gorm.DB, id string) (runAccessRow, error) {
	var source struct{ ID, Kind, DirectProjectID, IssueID string }
	const query = `SELECT id, COALESCE(kind, '') AS kind,
		mantis_execution.execution_inbox_run_project(execution_context) AS direct_project_id,
		COALESCE(mantis_execution.execution_inbox_run_issue(execution_context), '') AS issue_id
		FROM mantis_execution.runs WHERE id = ? FOR NO KEY UPDATE`
	err := tx.Raw(query, id).Scan(&source).Error
	if err != nil || source.ID == "" {
		return runAccessRow{}, err
	}
	if source.DirectProjectID == "" && source.Kind != domain.RunKindWorkspace {
		var issueID string
		if err := tx.Raw("SELECT id FROM mantis_execution.issues WHERE id = ? FOR SHARE", source.IssueID).
			Scan(&issueID).Error; err != nil {
			return runAccessRow{}, err
		}
		if issueID == "" {
			return runAccessRow{ID: source.ID, Kind: source.Kind}, nil
		}
	}
	var scope runAccessRow
	err = r.runAccessQueryFor(tx).Where("r.id = ?", source.ID).Scan(&scope).Error
	return scope, err
}

func canAcknowledgePostgresRunFailure(tx *gorm.DB, projectID string, actor domain.User) (bool, error) {
	var present bool
	if err := tx.Raw("SELECT EXISTS (SELECT 1 FROM mantis_execution.projects WHERE id = ?)", projectID).
		Scan(&present).Error; err != nil || !present {
		return false, err
	}
	return canAcknowledgeRunFailure(tx, projectID, actor)
}

func lockPostgresFailureWriter(tx *gorm.DB, projectID string, actor domain.User) (bool, error) {
	var actorID int64
	if err := tx.Raw("SELECT id FROM mantis_execution.users WHERE id = ? FOR SHARE", actor.ID).
		Scan(&actorID).Error; err != nil || actorID == 0 {
		return false, err
	}
	// A current grant may also be changed directly while the project row is
	// stable. Lock that grant before applying the common writer policy.
	var memberID int64
	if err := tx.Raw("SELECT user_id FROM mantis_execution.project_members WHERE project_id = ? AND user_id = ? FOR SHARE",
		projectID, actorID).Scan(&memberID).Error; err != nil {
		return false, err
	}
	return canAcknowledgeRunFailure(tx, projectID, actor)
}
