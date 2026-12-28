// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"agentflow/internal/domain"
	"agentflow/internal/workflowstore"
)

var errMySQLFamilyWorkflow = errors.New("MySQL family candidate workflow revision differs from the approved archive")

func checkMySQLScyllaFamilyWorkflows(ctx context.Context, tx *sql.Tx, expected []domain.WorkflowDefinition) error {
	for _, definition := range expected {
		found, err := checkMySQLFamilyWorkflowHead(ctx, tx, definition)
		if err != nil {
			return err
		}
		var id, entity, kind string
		var version, revision int
		var raw []byte
		// Read at most two rows to reject duplicate physical coordinates.
		rows, err := tx.QueryContext(ctx, `SELECT id, entity_id, kind, version, revision, payload
			FROM definition_revisions WHERE entity_id = ? AND kind = 'workflow' AND version = ? AND revision = ? LIMIT 2`,
			definition.ID, definition.Version, definition.Revision)
		if err != nil {
			return err
		}
		hasHistory := rows.Next()
		if hasHistory {
			var history domain.DefinitionRevision
			var payload domain.WorkflowDefinition
			err = rows.Scan(&id, &entity, &kind, &version, &revision, &raw)
			valid := err == nil && entity == definition.ID && kind == "workflow" && id != "" &&
				version == definition.Version && revision == definition.Revision &&
				json.Unmarshal(raw, &history) == nil && history.ID == id && history.Kind == kind &&
				history.EntityID == entity && history.Version == version && history.Revision == revision &&
				json.Unmarshal(history.Payload, &payload) == nil && workflowstore.SameRevision(payload, definition)
			if !valid || rows.Next() {
				rows.Close()
				return errMySQLFamilyWorkflow
			}
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return err
		}
		if !found && !hasHistory {
			return errMySQLFamilyWorkflow
		}
	}
	return nil
}

func checkMySQLFamilyWorkflowHead(ctx context.Context, tx *sql.Tx, expected domain.WorkflowDefinition) (bool, error) {
	var id string
	var raw []byte
	var other bool
	if expected.Generic {
		err := tx.QueryRowContext(ctx, `SELECT id, payload FROM generic_templates WHERE id = ?`, expected.ID).Scan(&id, &raw)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return false, err
		}
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM workflows WHERE id = ?)`, expected.ID).Scan(&other); err != nil {
			return false, err
		}
		if other {
			return false, errMySQLFamilyWorkflow
		}
		if id == "" {
			return false, nil
		}
		var bundle workflowstore.GenericTemplate
		if json.Unmarshal(raw, &bundle) != nil || bundle.Workflow.ProjectID != "" || bundle.Workflow.Shared || id != expected.ID {
			return false, errMySQLFamilyWorkflow
		}
		// Generic template heads may omit the flag in old SQL catalogs.
		return matchMySQLFamilyWorkflowHead(workflowstore.NormalizeGeneric(bundle.Workflow), expected)
	}
	var version, revision int
	var status string
	err := tx.QueryRowContext(ctx, `SELECT id, version, revision, status, payload FROM workflows WHERE id = ?`, expected.ID).
		Scan(&id, &version, &revision, &status, &raw)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return false, err
	}
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM generic_templates WHERE id = ?)`, expected.ID).Scan(&other); err != nil {
		return false, err
	}
	if other {
		return false, errMySQLFamilyWorkflow
	}
	if id == "" {
		return false, nil
	}
	var head domain.WorkflowDefinition
	if json.Unmarshal(raw, &head) != nil || id != expected.ID || head.Version != version || head.Revision != revision || head.Status != status {
		return false, errMySQLFamilyWorkflow
	}
	return matchMySQLFamilyWorkflowHead(head, expected)
}

func matchMySQLFamilyWorkflowHead(head, expected domain.WorkflowDefinition) (bool, error) {
	if head.ID != expected.ID || head.ProjectID != expected.ProjectID || head.Shared != expected.Shared || head.Generic != expected.Generic {
		return false, errMySQLFamilyWorkflow
	}
	if head.Version != expected.Version || head.Revision != expected.Revision {
		return false, nil
	}
	if !workflowstore.SameRevision(head, expected) {
		return false, errMySQLFamilyWorkflow
	}
	return true, nil
}
