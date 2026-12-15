// SPDX-License-Identifier: GPL-3.0-only
package executionstorage

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"maps"
	"slices"

	"agentflow/internal/domain"
)

func verifyPostgresMigrationAnchors(ctx context.Context, target *sql.Tx, root *MySQLSettledMigrationRoot) error {
	if err := verifyPostgresMigrationProject(ctx, target, root.tx, root.Project); err != nil {
		return err
	}
	if err := verifyPostgresMigrationWorkflow(ctx, target, root.tx, root.Workflow); err != nil {
		return err
	}
	return verifyPostgresMigrationRootScope(ctx, target, root, postgresMigrationProjectAccounts(root.Project))
}

func verifyPostgresMigrationRootScope(ctx context.Context, target *sql.Tx, root *MySQLSettledMigrationRoot, required map[int64]bool) error {
	if err := verifyPostgresMigrationRootAccounts(ctx, target, root, required); err != nil {
		return err
	}
	var scope domain.TelemetryContext
	if err := json.Unmarshal(root.Run.ExecutionContext, &scope); err != nil {
		return errors.New("invalid MySQL stage run scope")
	}
	if scope.IssueID != "" {
		if err := checkPostgresMigrationMatch(ctx, target, "linked issue scope", `SELECT EXISTS (
			SELECT 1 FROM mantis_execution.issues WHERE id = $1
			AND COALESCE(NULLIF(project_id, ''), NULLIF(payload->>'projectId', 'null')) = $2
			AND COALESCE(NULLIF(NULLIF(payload->>'projectId', 'null'), ''), $2) = $2)`, scope.IssueID, root.Project.ID); err != nil {
			return err
		}
	}
	return nil
}

func verifyPostgresMigrationProject(ctx context.Context, target, source *sql.Tx, project MySQLMigrationProjectEvidence) error {
	var sourceReferences []byte
	err := source.QueryRowContext(ctx, `SELECT JSON_OBJECT('id', JSON_EXTRACT(payload, '$.id'),
		'archivedAt', JSON_EXTRACT(payload, '$.archivedAt'), 'workflowId', JSON_EXTRACT(payload, '$.workflowId'),
		'sopBindings', JSON_EXTRACT(payload, '$.sopBindings'), 'sopPlaybooks', JSON_EXTRACT(payload, '$.sopPlaybooks'))
		FROM projects WHERE id = ?`, project.ID).Scan(&sourceReferences)
	if err != nil {
		return errors.New("could not read MySQL project staging references")
	}
	if err := checkMySQLMigrationJSON("projects.payload references", sourceReferences, '{', true); err != nil {
		return err
	}
	var owner sql.NullInt64
	if project.OwnerUserID != nil {
		owner = sql.NullInt64{Int64: *project.OwnerUserID, Valid: true}
	}
	if err := checkPostgresMigrationMatch(ctx, target, "project owner and workflow references", `SELECT EXISTS (SELECT 1
		FROM mantis_execution.projects WHERE id = $1 AND owner_user_id IS NOT DISTINCT FROM $2::bigint
		AND jsonb_build_object('id', payload->'id', 'archivedAt', payload->'archivedAt', 'workflowId', payload->'workflowId',
			'sopBindings', payload->'sopBindings', 'sopPlaybooks', payload->'sopPlaybooks') = $3::jsonb)`,
		project.ID, owner, string(sourceReferences)); err != nil {
		return err
	}
	rows, err := target.QueryContext(ctx, `SELECT user_id, COALESCE(role, '') FROM mantis_execution.project_members WHERE project_id = $1 ORDER BY user_id`, project.ID)
	if err != nil {
		return postgresMigrationStageError("read staged PostgreSQL project members", err)
	}
	defer rows.Close()
	seen := 0
	for rows.Next() {
		var member MySQLMigrationMember
		if err := rows.Scan(&member.UserID, &member.Role); err != nil {
			return postgresMigrationStageError("decode staged PostgreSQL project member", err)
		}
		if seen >= len(project.Members) || project.Members[seen] != member {
			return errors.New("PostgreSQL stage has mismatched project membership")
		}
		seen++
	}
	if err := rows.Err(); err != nil {
		return postgresMigrationStageError("read staged PostgreSQL project members", err)
	}
	if seen != len(project.Members) {
		return errors.New("PostgreSQL stage has mismatched project membership")
	}
	return nil
}

func postgresMigrationProjectAccounts(project MySQLMigrationProjectEvidence) map[int64]bool {
	required := make(map[int64]bool, len(project.Members)+1)
	if owner := project.OwnerUserID; owner != nil && *owner > 0 {
		required[*owner] = true
	}
	for _, member := range project.Members {
		required[member.UserID] = true
	}
	return required
}

func verifyPostgresMigrationRootAccounts(ctx context.Context, target *sql.Tx, root *MySQLSettledMigrationRoot, required map[int64]bool) error {
	// Project membership is checked separately. An existing run principal must
	// be resolvable. Legacy unkeyed roots can lack one. A retired approver may
	// be absent in both stores, with the original login retained in the receipt.
	if id := root.originalRun.ResponsibleUserID; id > 0 {
		required[id] = true
	}
	for _, raw := range root.Nodes {
		var node domain.NodeRun
		if err := json.Unmarshal(raw.Payload, &node); err != nil {
			return errors.New("invalid MySQL node identity during stage verification")
		}
		if node.Approval != nil && node.Approval.UserID > 0 {
			id := node.Approval.UserID
			if _, known := required[id]; !known {
				required[id] = false
			}
		}
	}
	return verifyPostgresMigrationAccounts(ctx, target, root.tx, required)
}

func verifyPostgresMigrationAccounts(ctx context.Context, target, source *sql.Tx, required map[int64]bool) error {
	for _, id := range slices.Sorted(maps.Keys(required)) {
		var login, role sql.NullString
		err := source.QueryRowContext(ctx, `SELECT login_name, platform_role FROM users WHERE id = ?`, id).Scan(&login, &role)
		if errors.Is(err, sql.ErrNoRows) && !required[id] {
			if err := checkPostgresMigrationMatch(ctx, target, "retired approval account ID", `SELECT NOT EXISTS (SELECT 1 FROM mantis_execution.users WHERE id = $1)`, id); err != nil {
				return err
			}
			continue
		}
		if err != nil || !login.Valid || login.String == "" {
			return errors.New("MySQL source staging account binding is missing or incomplete")
		}
		if err := checkMySQLMigrationText("users.login_name", login.String); err != nil {
			return err
		}
		if err := checkMySQLMigrationText("users.platform_role", role.String); err != nil {
			return err
		}
		if err := checkPostgresMigrationMatch(ctx, target, "account ID, login, or platform role", `SELECT COUNT(*) = 1
			AND COALESCE(bool_and(id = $1 AND login_name = $2 AND platform_role IS NOT DISTINCT FROM $3::text), false)
			FROM mantis_execution.users WHERE id = $1 OR lower(login_name) = lower($2)`, id, login.String, role); err != nil {
			return err
		}
	}
	return nil
}

func verifyPostgresMigrationWorkflow(ctx context.Context, target, source *sql.Tx, workflow MySQLMigrationWorkflowEvidence) error {
	if workflow.Head == nil {
		if err := checkPostgresMigrationMatch(ctx, target, "absent source workflow head", `SELECT
			NOT EXISTS (SELECT 1 FROM mantis_execution.workflows WHERE id = $1)
			AND NOT EXISTS (SELECT 1 FROM mantis_execution.generic_templates WHERE id = $1)`, workflow.ID); err != nil {
			return err
		}
	} else if err := verifyPostgresMigrationWorkflowHead(ctx, target, source, workflow); err != nil {
		return err
	}
	if err := checkPostgresMigrationMatch(ctx, target, "workflow revision roster", `SELECT COUNT(*) = $2
		FROM mantis_execution.definition_revisions WHERE kind = 'workflow' AND entity_id = $1`, workflow.ID, len(workflow.Revisions)); err != nil {
		return err
	}
	for _, revision := range workflow.Revisions {
		var sourceWrapper, sourceRevision []byte
		err := source.QueryRowContext(ctx, `SELECT CAST(payload AS CHAR CHARACTER SET utf8mb4),
			CAST(JSON_EXTRACT(payload, '$.payload') AS CHAR CHARACTER SET utf8mb4)
			FROM definition_revisions WHERE id = ? AND kind = 'workflow' AND entity_id = ?`, revision.ID, workflow.ID).
			Scan(&sourceWrapper, &sourceRevision)
		if err != nil || !mysqlMigrationDigestMatches(sourceRevision, revision.Definition.SHA256) {
			return errors.New("MySQL source workflow revision disagrees with its source evidence")
		}
		if err := checkMySQLMigrationJSON("definition_revisions.payload", sourceWrapper, '{', true); err != nil {
			return err
		}
		if err := checkPostgresMigrationMatch(ctx, target, "original workflow revision", `SELECT EXISTS (SELECT 1
			FROM mantis_execution.definition_revisions WHERE id = $1 AND kind = 'workflow' AND entity_id = $2
			AND COALESCE(version, 0) = $3 AND COALESCE(revision, 0) = $4 AND payload = $5::jsonb)`,
			revision.ID, workflow.ID, revision.Definition.Version, revision.Definition.Revision, string(sourceWrapper)); err != nil {
			return err
		}
	}
	return nil
}

func verifyPostgresMigrationWorkflowHead(ctx context.Context, target, source *sql.Tx, workflow MySQLMigrationWorkflowEvidence) error {
	var sourceBody []byte
	if workflow.Origin == mysqlMigrationGenericWorkflow {
		err := source.QueryRowContext(ctx, `SELECT CAST(JSON_EXTRACT(payload, '$.Workflow') AS CHAR CHARACTER SET utf8mb4)
			FROM generic_templates WHERE id = ?`, workflow.ID).Scan(&sourceBody)
		if err != nil || !mysqlMigrationDigestMatches(sourceBody, workflow.Head.SHA256) {
			return errors.New("MySQL source generic workflow head disagrees with its source evidence")
		}
		if err := checkMySQLMigrationJSON("generic_templates.payload.Workflow", sourceBody, '{', true); err != nil {
			return err
		}
		return checkPostgresMigrationMatch(ctx, target, "generic workflow head", `SELECT
			EXISTS (SELECT 1 FROM mantis_execution.generic_templates WHERE id = $1 AND payload->'Workflow' = $2::jsonb)
			AND NOT EXISTS (SELECT 1 FROM mantis_execution.workflows WHERE id = $1)`, workflow.ID, string(sourceBody))
	}
	err := source.QueryRowContext(ctx, `SELECT CAST(payload AS CHAR CHARACTER SET utf8mb4) FROM workflows WHERE id = ?`, workflow.ID).Scan(&sourceBody)
	if err != nil || !mysqlMigrationDigestMatches(sourceBody, workflow.Head.SHA256) {
		return errors.New("MySQL source workflow head disagrees with its source evidence")
	}
	if err := checkMySQLMigrationJSON("workflows.payload", sourceBody, '{', true); err != nil {
		return err
	}
	return checkPostgresMigrationMatch(ctx, target, "workflow head", `SELECT
		EXISTS (SELECT 1 FROM mantis_execution.workflows WHERE id = $1 AND payload = $2::jsonb
			AND COALESCE(version, 0) = $3 AND COALESCE(revision, 0) = $4 AND COALESCE(status, '') = $5)
		AND NOT EXISTS (SELECT 1 FROM mantis_execution.generic_templates WHERE id = $1)`,
		workflow.ID, string(sourceBody), workflow.Head.Version, workflow.Head.Revision, workflow.Head.Status)
}

func mysqlMigrationDigestMatches(value []byte, expected string) bool {
	sum := sha256.Sum256(value)
	return hex.EncodeToString(sum[:]) == expected
}

func checkPostgresMigrationMatch(ctx context.Context, tx *sql.Tx, label, query string, args ...any) error {
	var matches bool
	if err := tx.QueryRowContext(ctx, query, args...).Scan(&matches); err != nil {
		return postgresMigrationStageError("verify PostgreSQL stage "+label, err)
	}
	if !matches {
		return errors.New("PostgreSQL stage has mismatched " + label)
	}
	return nil
}
