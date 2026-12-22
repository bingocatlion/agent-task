// SPDX-License-Identifier: GPL-3.0-only

package repo

import (
	"context"
	"time"

	"agentflow/internal/accountstore"
	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"gorm.io/gorm"
)

func readSQLiteFailure(tx *gorm.DB, row sqliteInboxHeader) (runFailureEpisode, sqliteInboxNode, error) {
	var episode runFailureEpisode
	var node sqliteInboxNode
	const marker = `SELECT failure_id AS id, execution_generation AS generation
		FROM execution_run_failure_episodes WHERE run_id = ?`
	if err := tx.Raw(marker, row.ID).Scan(&episode).Error; err != nil {
		return episode, node, err
	}
	if episode.ID == "" || episode.Generation != row.Generation {
		return episode, node, ErrSQLiteActionInboxUnavailable
	}
	const origin = `SELECT node_id, status, COALESCE(attempt, 0) AS attempt, rework_count
		FROM execution_inbox_failed_nodes WHERE run_id = ? ORDER BY node_id LIMIT 1`
	err := tx.Raw(origin, row.ID).Scan(&node).Error
	return episode, node, err
}

func readSQLiteFailureReceipt(tx *gorm.DB, key runFailureKey) (*runstore.RunFailureReceipt, error) {
	var timestamp string
	const query = `SELECT acknowledged_at FROM execution_run_failure_acknowledgements
		WHERE project_id = ? AND run_id = ? AND failure_id = ? AND node_id = ? AND node_attempt = ? AND rework_count = ?`
	if err := tx.Raw(query, key.args()...).Scan(&timestamp).Error; err != nil || timestamp == "" {
		return nil, err
	}
	when, err := time.Parse(time.RFC3339Nano, timestamp)
	if err != nil {
		return nil, err
	}
	return &runstore.RunFailureReceipt{FailureID: key.failureID, AcknowledgedAt: when}, nil
}

// canAcknowledgeRunFailure authorizes the same stored project writer
// roles as a Run control. A recorded acknowledgement additionally requires
// an extant signed-in actor even when ordinary routes allow anonymous access.
func canAcknowledgeRunFailure(tx *gorm.DB, projectID string, actor domain.User) (bool, error) {
	if actor.ID <= 0 || accountstore.CanonicalLogin(actor.LoginName) == "" {
		return false, nil
	}
	user, found, err := readIdentity(tx.Where("id = ?", actor.ID))
	if err != nil || !found || accountstore.CanonicalLogin(user.LoginName) != accountstore.CanonicalLogin(actor.LoginName) {
		return false, err
	}
	if IsAllowlistedPlatformAdmin(user.LoginName) || domain.IsPlatformAdmin(user) {
		return true, nil
	}
	var membership struct {
		ProjectID         string
		OwnerID, MemberID int64
		Role              string
		HasMembers        bool
	}
	const query = `SELECT p.id AS project_id, COALESCE(p.owner_user_id, 0) AS owner_id,
		COALESCE(m.user_id, 0) AS member_id, m.role,
		EXISTS (SELECT 1 FROM project_members roster WHERE roster.project_id = p.id) AS has_members
		FROM projects p LEFT JOIN project_members m ON m.project_id = p.id AND m.user_id = ?
		WHERE p.id = ?`
	if err := tx.Raw(query, actor.ID, projectID).Scan(&membership).Error; err != nil || membership.ProjectID == "" {
		return false, err
	}
	if membership.OwnerID == 0 && !membership.HasMembers {
		return true, nil
	}
	project := domain.Project{OwnerID: membership.OwnerID}
	if membership.MemberID != 0 {
		project.Members = []domain.ProjectMember{{UserID: membership.MemberID, Role: membership.Role}}
	}
	return project.HasWritableMember(actor.ID), nil
}

// AcknowledgeSQLiteRunFailure uses the audited SQLite driver's immediate
// writer transaction. Role, scope, revision and node cannot change between
// these reads and the receipt insert.
func (r *RunsRepo) AcknowledgeSQLiteRunFailure(ctx context.Context, id string, actor domain.User,
	want runstore.RunFailureAcknowledgement,
) (runstore.RunFailureReceipt, error) {
	var receipt runstore.RunFailureReceipt
	if !r.SQLiteActionInboxAvailable() {
		return receipt, ErrSQLiteActionInboxUnavailable
	}
	if id == "" || !want.Valid() {
		return receipt, runstore.ErrRunFailureInvalid
	}
	err := r.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var scope runAccessRow
		if err := r.runAccessQueryFor(tx).Where("r.id = ?", id).Scan(&scope).Error; err != nil {
			return err
		}
		if scope.ID == "" {
			return runstore.ErrRunFailureNotFound
		}
		access := scope.access()
		if access.ProjectID != want.ProjectID || access.PersonalWorkspace || scope.Kind == domain.RunKindWorkspace {
			return runstore.ErrRunFailureForbidden
		}
		allowed, err := canAcknowledgeRunFailure(tx, access.ProjectID, actor)
		if err != nil {
			return err
		}
		if !allowed {
			return runstore.ErrRunFailureForbidden
		}
		row, err := readSQLiteInboxHeader(tx, id)
		if err != nil {
			return err
		}
		if row.Status != "failed" || row.Mode == "group" ||
			row.Purpose == domain.RunPurposeEvolutionReplay || row.Generation != *want.ExecutionGeneration {
			return runstore.ErrRunFailureStale
		}
		scan := sqliteInboxScan{repo: r, tx: tx, projectID: access.ProjectID}
		attached, err := scan.attached(row)
		if err != nil {
			return err
		}
		if !attached {
			return runstore.ErrRunFailureStale
		}
		failure, node, err := readSQLiteFailure(tx, row)
		if err != nil {
			return err
		}
		if failure.ID != want.FailureID || node.NodeID != want.NodeID ||
			(node.NodeID != "" && *node.expectation() != *want.Expected) {
			return runstore.ErrRunFailureStale
		}
		key := runFailureKey{projectID: access.ProjectID, runID: id, failureID: failure.ID, node: node}
		prior, err := readSQLiteFailureReceipt(tx, key)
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
		receipt = runstore.RunFailureReceipt{FailureID: failure.ID, AcknowledgedAt: time.Now().UTC()}
		const insert = `INSERT INTO execution_run_failure_acknowledgements
			(project_id, run_id, failure_id, node_id, node_attempt, rework_count, actor_id, execution_generation, run_revision, acknowledged_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`
		return tx.Exec(insert, append(key.args(), actor.ID, row.Generation, row.Revision, receipt.AcknowledgedAt.Format(time.RFC3339Nano))...).Error
	})
	if err != nil {
		return runstore.RunFailureReceipt{}, err
	}
	return receipt, nil
}
