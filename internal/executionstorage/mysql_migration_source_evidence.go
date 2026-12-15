// SPDX-License-Identifier: GPL-3.0-only
package executionstorage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"agentflow/internal/domain"
)

// MySQLMigrationSourceEvidence records scoped identities and fingerprints of
// MySQL's native JSON representation. It cannot reconstruct definitions or
// restore execution state. A cutover still requires a separate writer fence.
type MySQLMigrationSourceEvidence struct {
	Kind              string                           `json:"kind"`
	Version           int                              `json:"version"`
	DigestFormat      string                           `json:"digestFormat"`
	Project           MySQLMigrationProjectEvidence    `json:"project"`
	Dispatches        []MySQLDispatchAuditKey          `json:"dispatches"`
	Workflows         []MySQLMigrationWorkflowEvidence `json:"workflows"`
	DispatchSnapshots []MySQLMigrationDispatchSnapshot `json:"dispatchSnapshots"`
	RunEvidence       []MySQLMigrationRunEvidence      `json:"runEvidence"`
}

type MySQLMigrationProjectEvidence struct {
	ID                 string                 `json:"id"`
	OwnerUserID        *int64                 `json:"ownerUserId,string"`
	Archived           bool                   `json:"archived"`
	Members            []MySQLMigrationMember `json:"members"`
	WorkflowReferences []string               `json:"workflowReferences"`
}

type MySQLMigrationMember struct {
	UserID int64  `json:"userId,string"`
	Role   string `json:"role"`
}

// CollectMySQLMigrationSourceEvidence extends the dispatch audit with project
// membership, workflow identities, and frozen snapshot evidence. Workflow
// references come from the project default/LOOP bindings and keyed run receipts.
func CollectMySQLMigrationSourceEvidence(ctx context.Context, db *sql.DB, projectID string) (MySQLMigrationSourceEvidence, error) {
	tx, err := beginMySQLMigrationSnapshot(ctx, db, projectID)
	if err != nil {
		return MySQLMigrationSourceEvidence{}, err
	}
	defer tx.Rollback()
	project, err := readMySQLMigrationProject(ctx, tx, projectID)
	if err != nil {
		return MySQLMigrationSourceEvidence{}, err
	}
	dispatches, err := readMySQLDispatchAuditKeys(ctx, tx, projectID)
	if err != nil {
		return MySQLMigrationSourceEvidence{}, err
	}
	snapshots, err := readMySQLMigrationDispatchSnapshots(ctx, tx, projectID, dispatches)
	if err != nil {
		return MySQLMigrationSourceEvidence{}, err
	}
	workflows, err := readMySQLMigrationWorkflows(ctx, tx, projectID, project.WorkflowReferences, mysqlDispatchWorkflowScopes(snapshots))
	if err != nil {
		return MySQLMigrationSourceEvidence{}, err
	}
	runs, err := readMySQLMigrationRunEvidence(ctx, tx, dispatches)
	if err != nil {
		return MySQLMigrationSourceEvidence{}, err
	}
	tables := slices.Concat(mysqlDispatchAuditTables, []string{"project_members", "workflows", "generic_templates", "definition_revisions",
		"run_events", "run_telemetry", "run_artifacts", "run_artifact_blobs", "run_artifact_blob_chunks"})
	if err := commitMySQLMigrationSnapshot(ctx, tx, tables); err != nil {
		return MySQLMigrationSourceEvidence{}, err
	}
	return MySQLMigrationSourceEvidence{
		Kind: "mysql-migration-source-evidence", Version: 1, DigestFormat: "sha256/mysql-json-utf8",
		Project: project, Dispatches: dispatches, Workflows: workflows, DispatchSnapshots: snapshots, RunEvidence: runs,
	}, nil
}

type mysqlProjectWorkflowBinding struct {
	WorkflowID string `json:"workflowId"`
}

type mysqlMigrationProjectMetadata struct {
	ID           string                        `json:"id"`
	WorkflowID   string                        `json:"workflowId"`
	SOPBindings  []mysqlProjectWorkflowBinding `json:"sopBindings"`
	SOPPlaybooks []struct {
		Bindings []mysqlProjectWorkflowBinding `json:"bindings"`
	} `json:"sopPlaybooks"`
}

func readMySQLMigrationProject(ctx context.Context, tx *sql.Tx, projectID string) (MySQLMigrationProjectEvidence, error) {
	var project MySQLMigrationProjectEvidence
	var owner, ownerAccount sql.NullInt64
	var metadata []byte
	err := tx.QueryRowContext(ctx, `SELECT p.id, p.owner_user_id, u.id,
		COALESCE(NULLIF(JSON_UNQUOTE(JSON_EXTRACT(p.payload, '$.archivedAt')), 'null'), '') <> '',
		JSON_OBJECT('id', JSON_EXTRACT(p.payload, '$.id'), 'workflowId', JSON_EXTRACT(p.payload, '$.workflowId'),
			'sopBindings', JSON_EXTRACT(p.payload, '$.sopBindings'), 'sopPlaybooks', JSON_EXTRACT(p.payload, '$.sopPlaybooks'))
		FROM projects AS p LEFT JOIN users AS u ON u.id = p.owner_user_id WHERE p.id = ?`, projectID).
		Scan(&project.ID, &owner, &ownerAccount, &project.Archived, &metadata)
	if err != nil {
		return project, fmt.Errorf("read MySQL migration project identity: %w", err)
	}
	var payload mysqlMigrationProjectMetadata
	if err := json.Unmarshal(metadata, &payload); err != nil || project.ID != projectID || payload.ID != projectID {
		return project, errors.New("MySQL migration project has conflicting packed and physical IDs")
	}
	if owner.Valid {
		if owner.Int64 < 0 || owner.Int64 > 0 && !ownerAccount.Valid {
			return project, errors.New("MySQL migration project owner account is missing or invalid")
		}
		project.OwnerUserID = &owner.Int64
	}
	project.WorkflowReferences, err = mysqlProjectWorkflowReferences(payload)
	if err != nil {
		return project, err
	}
	project.Members, err = readMySQLMigrationMembers(ctx, tx, projectID)
	return project, err
}

func mysqlProjectWorkflowReferences(project mysqlMigrationProjectMetadata) ([]string, error) {
	bindings := slices.Clone(project.SOPBindings)
	for _, playbook := range project.SOPPlaybooks {
		bindings = append(bindings, playbook.Bindings...)
	}
	if project.WorkflowID != "" {
		bindings = append(bindings, mysqlProjectWorkflowBinding{WorkflowID: project.WorkflowID})
	}
	refs := make(map[string]struct{}, len(bindings))
	for _, binding := range bindings {
		if binding.WorkflowID == "" || strings.TrimSpace(binding.WorkflowID) != binding.WorkflowID {
			return nil, errors.New("MySQL migration project has an invalid workflow binding ID")
		}
		refs[binding.WorkflowID] = struct{}{}
	}
	return append(make([]string, 0, len(refs)), slices.Sorted(maps.Keys(refs))...), nil
}

func readMySQLMigrationMembers(ctx context.Context, tx *sql.Tx, projectID string) ([]MySQLMigrationMember, error) {
	rows, err := tx.QueryContext(ctx, `SELECT m.project_id, m.user_id, COALESCE(m.role, ''), u.id
		FROM project_members AS m LEFT JOIN users AS u ON u.id = m.user_id
		WHERE m.project_id = ? ORDER BY m.user_id`, projectID)
	if err != nil {
		return nil, fmt.Errorf("read MySQL migration project members: %w", err)
	}
	defer rows.Close()
	members := make([]MySQLMigrationMember, 0)
	for rows.Next() {
		var member MySQLMigrationMember
		var memberProject string
		var account sql.NullInt64
		if err := rows.Scan(&memberProject, &member.UserID, &member.Role, &account); err != nil {
			return nil, fmt.Errorf("scan MySQL migration project members: %w", err)
		}
		if memberProject != projectID || !account.Valid || member.UserID <= 0 ||
			len(members) != 0 && members[len(members)-1].UserID == member.UserID {
			return nil, errors.New("MySQL migration project has an inconsistent or missing member account")
		}
		if _, ok := domain.NormalizeProjectMemberRole(member.Role); !ok {
			return nil, errors.New("MySQL migration project has an invalid member role")
		}
		members = append(members, member)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read MySQL migration project members: %w", err)
	}
	return members, nil
}
