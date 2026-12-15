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
)

const (
	mysqlMigrationProjectWorkflow  = "project"
	mysqlMigrationGenericWorkflow  = "generic_reference"
	mysqlMigrationUnscopedWorkflow = "unscoped_reference"
)

type MySQLMigrationWorkflowEvidence struct {
	ID        string                    `json:"id"`
	Origin    string                    `json:"origin"`
	Head      *MySQLMigrationDefinition `json:"head,omitempty"`
	Revisions []MySQLMigrationRevision  `json:"revisions"`
}

type MySQLMigrationDefinition struct {
	Version           int    `json:"version"`
	Revision          int    `json:"revision"`
	PublishedRevision *int   `json:"publishedRevision"`
	Status            string `json:"status"`
	Source            string `json:"source"`
	SHA256            string `json:"sha256"`
}

type MySQLMigrationRevision struct {
	ID         string                   `json:"id"`
	Origin     string                   `json:"origin"`
	Definition MySQLMigrationDefinition `json:"definition"`
}

type MySQLMigrationDispatchSnapshot struct {
	Key        string                   `json:"key"`
	RunID      string                   `json:"runId"`
	WorkflowID string                   `json:"workflowId"`
	Origin     string                   `json:"origin"`
	Definition MySQLMigrationDefinition `json:"definition"`
}

type mysqlMigrationWorkflowScope struct {
	workflowID string
	origin     string
}

type mysqlMigrationRunSnapshot struct {
	scope      mysqlMigrationWorkflowScope
	definition MySQLMigrationDefinition
}

type mysqlMigrationWorkflowMetadata struct {
	ID                string `json:"id"`
	ProjectID         string `json:"projectId"`
	Generic           bool   `json:"generic"`
	Version           int    `json:"version"`
	Revision          int    `json:"revision"`
	PublishedRevision *int   `json:"publishedRevision"`
	Status            string `json:"status"`
}

// The SQL expressions supplied here refer to constant source columns/paths.
// Raw JSON stays on the server; only identity fields and the source digest cross
// the connection. SHA2 hashes MySQL's UTF-8 rendering of the stored JSON value.
func mysqlMigrationDefinitionProjection(source string) string {
	return fmt.Sprintf(`JSON_OBJECT('id', JSON_EXTRACT(%[1]s, '$.id'),
		'projectId', JSON_EXTRACT(%[1]s, '$.projectId'), 'generic', JSON_EXTRACT(%[1]s, '$.generic'),
		'version', JSON_EXTRACT(%[1]s, '$.version'), 'revision', JSON_EXTRACT(%[1]s, '$.revision'),
		'publishedRevision', JSON_EXTRACT(%[1]s, '$.publishedRevision'), 'status', JSON_EXTRACT(%[1]s, '$.status')),
		SHA2(CAST(%[1]s AS CHAR CHARACTER SET utf8mb4), 256)`, source)
}

func decodeMySQLMigrationDefinition(raw []byte, digest, source string) (mysqlMigrationWorkflowMetadata, MySQLMigrationDefinition, error) {
	var metadata mysqlMigrationWorkflowMetadata
	if err := json.Unmarshal(raw, &metadata); err != nil || metadata.ID == "" || strings.TrimSpace(metadata.ID) != metadata.ID ||
		!mysqlDispatchAuditFingerprint.MatchString(digest) || metadata.Version < 0 || metadata.Revision < 0 ||
		metadata.PublishedRevision != nil && (*metadata.PublishedRevision < 0 || *metadata.PublishedRevision > metadata.Revision) {
		return metadata, MySQLMigrationDefinition{}, errors.New("invalid source workflow identity, revision, or digest")
	}
	switch metadata.Status {
	case "", "draft", "published", "archived":
	default:
		return metadata, MySQLMigrationDefinition{}, errors.New("invalid source workflow status")
	}
	return metadata, MySQLMigrationDefinition{
		Version: metadata.Version, Revision: metadata.Revision, PublishedRevision: metadata.PublishedRevision,
		Status: metadata.Status, Source: source, SHA256: digest,
	}, nil
}

func mysqlMigrationWorkflowOrigin(projectID string, meta mysqlMigrationWorkflowMetadata) (string, error) {
	switch {
	case meta.ProjectID != "" && (meta.ProjectID != projectID || meta.Generic):
		return "", errors.New("source workflow has conflicting or cross-project scope")
	case meta.ProjectID == projectID:
		return mysqlMigrationProjectWorkflow, nil
	case meta.Generic:
		return mysqlMigrationGenericWorkflow, nil
	default:
		return mysqlMigrationUnscopedWorkflow, nil
	}
}

func mysqlMigrationHistoryMatches(current, historical string) bool {
	// A legacy global ordinary definition can acquire a project. Old snapshots
	// keep their original empty project ID after that write.
	return current == historical || current == mysqlMigrationProjectWorkflow && historical == mysqlMigrationUnscopedWorkflow
}

func readMySQLMigrationDispatchSnapshots(ctx context.Context, tx *sql.Tx, projectID string, dispatches []MySQLDispatchAuditKey) ([]MySQLMigrationDispatchSnapshot, error) {
	snapshots := make([]MySQLMigrationDispatchSnapshot, 0)
	for _, dispatch := range dispatches {
		if dispatch.Run == nil {
			continue
		}
		snapshot, err := readMySQLMigrationRunSnapshot(ctx, tx, projectID, dispatch.RunID, dispatch.Run.WorkflowID)
		if err != nil {
			return nil, err
		}
		snapshots = append(snapshots, MySQLMigrationDispatchSnapshot{
			Key: dispatch.Key, RunID: dispatch.RunID, WorkflowID: snapshot.scope.workflowID, Origin: snapshot.scope.origin, Definition: snapshot.definition,
		})
	}
	return snapshots, nil
}

func readMySQLMigrationRunSnapshot(ctx context.Context, tx *sql.Tx, projectID, runID, workflowID string) (mysqlMigrationRunSnapshot, error) {
	var id, digest string
	var raw []byte
	query := `SELECT id, ` + mysqlMigrationDefinitionProjection("snapshot") + ` FROM runs WHERE id = ?`
	if err := tx.QueryRowContext(ctx, query, runID).Scan(&id, &raw, &digest); err != nil {
		return mysqlMigrationRunSnapshot{}, fmt.Errorf("read MySQL migration run snapshot: %w", err)
	}
	meta, definition, err := decodeMySQLMigrationDefinition(raw, digest, "runs.snapshot")
	if err != nil || id != runID || meta.ID != workflowID {
		return mysqlMigrationRunSnapshot{}, errors.New("MySQL migration run snapshot has inconsistent workflow identity")
	}
	origin, err := mysqlMigrationWorkflowOrigin(projectID, meta)
	if err != nil {
		return mysqlMigrationRunSnapshot{}, err
	}
	return mysqlMigrationRunSnapshot{scope: mysqlMigrationWorkflowScope{workflowID: workflowID, origin: origin}, definition: definition}, nil
}

func mysqlDispatchWorkflowScopes(snapshots []MySQLMigrationDispatchSnapshot) []mysqlMigrationWorkflowScope {
	scopes := make([]mysqlMigrationWorkflowScope, 0, len(snapshots))
	for _, snapshot := range snapshots {
		scopes = append(scopes, mysqlMigrationWorkflowScope{workflowID: snapshot.WorkflowID, origin: snapshot.Origin})
	}
	return scopes
}

func readMySQLMigrationWorkflows(ctx context.Context, tx *sql.Tx, projectID string, references []string, scopes []mysqlMigrationWorkflowScope) ([]MySQLMigrationWorkflowEvidence, error) {
	workflows, err := readMySQLMigrationOwnedHeads(ctx, tx, projectID)
	if err != nil {
		return nil, err
	}
	ownedHistory, err := readMySQLMigrationOwnedHistoryIDs(ctx, tx, projectID)
	if err != nil {
		return nil, err
	}
	for _, id := range ownedHistory {
		workflows[id] = MySQLMigrationWorkflowEvidence{ID: id, Origin: mysqlMigrationProjectWorkflow, Head: workflows[id].Head}
	}
	requiredHead := make(map[string]bool, len(references))
	for _, id := range references {
		workflow := workflows[id]
		workflow.ID = id
		workflows[id] = workflow
		requiredHead[id] = true
	}
	for _, scope := range scopes {
		workflow := workflows[scope.workflowID]
		if workflow.Origin == "" || workflow.Head == nil && workflow.Origin == mysqlMigrationUnscopedWorkflow && scope.origin == mysqlMigrationProjectWorkflow {
			workflow.Origin = scope.origin
		}
		if !mysqlMigrationHistoryMatches(workflow.Origin, scope.origin) {
			return nil, errors.New("MySQL migration workflow snapshot has conflicting ownership")
		}
		workflow.ID = scope.workflowID
		workflows[workflow.ID] = workflow
	}
	result := make([]MySQLMigrationWorkflowEvidence, 0, len(workflows))
	for _, id := range slices.Sorted(maps.Keys(workflows)) {
		workflow := workflows[id]
		if workflow.Head == nil {
			origin, head, err := readMySQLMigrationWorkflowHead(ctx, tx, projectID, id)
			if err != nil {
				return nil, err
			}
			if head != nil {
				if workflow.Origin != "" && !mysqlMigrationHistoryMatches(origin, workflow.Origin) {
					return nil, errors.New("MySQL migration workflow head conflicts with historical ownership")
				}
				workflow.Head, workflow.Origin = head, origin
			}
		}
		if workflow.Head == nil && requiredHead[id] {
			return nil, errors.New("MySQL migration project refers to a missing active workflow head")
		}
		workflow.Revisions, err = readMySQLMigrationRevisions(ctx, tx, projectID, workflow)
		if err != nil {
			return nil, err
		}
		result = append(result, workflow)
	}
	return result, nil
}

func mysqlMigrationPhysicalWorkflowSQL() string {
	return `SELECT w.id, COALESCE(w.version, 0), COALESCE(w.revision, 0), COALESCE(w.status, ''), g.id, ` +
		mysqlMigrationDefinitionProjection("w.payload") + ` FROM workflows AS w LEFT JOIN generic_templates AS g ON g.id = w.id`
}

type mysqlMigrationWorkflowScanner interface {
	Scan(...any) error
}

func scanMySQLMigrationPhysicalWorkflow(row mysqlMigrationWorkflowScanner, projectID string) (MySQLMigrationWorkflowEvidence, error) {
	var workflow MySQLMigrationWorkflowEvidence
	var version, revision int
	var status, digest string
	var genericID sql.NullString
	var raw []byte
	if err := row.Scan(&workflow.ID, &version, &revision, &status, &genericID, &raw, &digest); err != nil {
		return workflow, err
	}
	if genericID.Valid {
		return workflow, errors.New("physical workflow ID conflicts with a generic template ID")
	}
	meta, definition, err := decodeMySQLMigrationDefinition(raw, digest, "workflows.payload")
	if err != nil || meta.ID != workflow.ID || meta.Version != version || meta.Revision != revision || meta.Status != status || meta.Generic {
		return workflow, errors.New("physical workflow identity or revision conflicts with its definition")
	}
	workflow.Origin, err = mysqlMigrationWorkflowOrigin(projectID, meta)
	workflow.Head = &definition
	return workflow, err
}

func readMySQLMigrationOwnedHeads(ctx context.Context, tx *sql.Tx, projectID string) (map[string]MySQLMigrationWorkflowEvidence, error) {
	rows, err := tx.QueryContext(ctx, mysqlMigrationPhysicalWorkflowSQL()+` WHERE JSON_UNQUOTE(JSON_EXTRACT(w.payload, '$.projectId')) = ?`, projectID)
	if err != nil {
		return nil, fmt.Errorf("read MySQL migration workflow heads: %w", err)
	}
	defer rows.Close()
	workflows := make(map[string]MySQLMigrationWorkflowEvidence)
	for rows.Next() {
		workflow, err := scanMySQLMigrationPhysicalWorkflow(rows, projectID)
		if err != nil {
			return nil, fmt.Errorf("scan MySQL migration workflow head: %w", err)
		}
		if _, exists := workflows[workflow.ID]; exists || workflow.Origin != mysqlMigrationProjectWorkflow {
			return nil, errors.New("duplicate or out-of-scope MySQL migration workflow head")
		}
		workflows[workflow.ID] = workflow
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read MySQL migration workflow heads: %w", err)
	}
	return workflows, nil
}

func readMySQLMigrationWorkflowHead(ctx context.Context, tx *sql.Tx, projectID, id string) (string, *MySQLMigrationDefinition, error) {
	row := tx.QueryRowContext(ctx, mysqlMigrationPhysicalWorkflowSQL()+` WHERE w.id = ?`, id)
	physical, err := scanMySQLMigrationPhysicalWorkflow(row, projectID)
	if err == nil {
		if physical.ID != id {
			return "", nil, errors.New("referenced physical workflow ID does not exactly match")
		}
		return physical.Origin, physical.Head, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return "", nil, fmt.Errorf("read referenced MySQL migration workflow head: %w", err)
	}
	var storedID, digest string
	var raw []byte
	err = tx.QueryRowContext(ctx, `SELECT id, `+mysqlMigrationDefinitionProjection(`JSON_EXTRACT(payload, '$.Workflow')`)+
		` FROM generic_templates WHERE id = ?`, id).Scan(&storedID, &raw, &digest)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil, nil
	}
	if err != nil {
		return "", nil, fmt.Errorf("read referenced MySQL generic workflow head: %w", err)
	}
	meta, definition, err := decodeMySQLMigrationDefinition(raw, digest, "generic_templates.payload.Workflow")
	// The repository derives Generic=true from the template table even for old
	// template heads whose packed workflow omitted that flag.
	if err != nil || storedID != id || meta.ID != id || meta.ProjectID != "" {
		return "", nil, errors.New("referenced generic workflow has conflicting identity or scope")
	}
	return mysqlMigrationGenericWorkflow, &definition, nil
}

func readMySQLMigrationOwnedHistoryIDs(ctx context.Context, tx *sql.Tx, projectID string) ([]string, error) {
	rows, err := tx.QueryContext(ctx, `SELECT DISTINCT entity_id FROM definition_revisions
		WHERE kind = 'workflow' AND JSON_UNQUOTE(JSON_EXTRACT(payload, '$.payload.projectId')) = ?`, projectID)
	if err != nil {
		return nil, fmt.Errorf("read MySQL migration historical workflow IDs: %w", err)
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil || id == "" || strings.TrimSpace(id) != id {
			return nil, errors.New("invalid source historical workflow ID")
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read MySQL migration historical workflow IDs: %w", err)
	}
	return ids, nil
}

type mysqlMigrationRevisionMetadata struct {
	ID       string `json:"id"`
	Kind     string `json:"kind"`
	EntityID string `json:"entityId"`
	Version  int    `json:"version"`
	Revision int    `json:"revision"`
}

func readMySQLMigrationRevisions(ctx context.Context, tx *sql.Tx, projectID string, workflow MySQLMigrationWorkflowEvidence) ([]MySQLMigrationRevision, error) {
	query := `SELECT id, kind, entity_id, COALESCE(version, 0), COALESCE(revision, 0),
		JSON_OBJECT('id', JSON_EXTRACT(payload, '$.id'), 'kind', JSON_EXTRACT(payload, '$.kind'),
			'entityId', JSON_EXTRACT(payload, '$.entityId'), 'version', JSON_EXTRACT(payload, '$.version'),
			'revision', JSON_EXTRACT(payload, '$.revision')), ` +
		mysqlMigrationDefinitionProjection(`JSON_EXTRACT(payload, '$.payload')`) + ` FROM definition_revisions
		WHERE kind = 'workflow' AND entity_id = ? ORDER BY revision, version, CAST(id AS BINARY)`
	rows, err := tx.QueryContext(ctx, query, workflow.ID)
	if err != nil {
		return nil, fmt.Errorf("read MySQL migration workflow revisions: %w", err)
	}
	defer rows.Close()
	revisions := make([]MySQLMigrationRevision, 0)
	seen := make(map[string]bool)
	for rows.Next() {
		var physical, wrapper mysqlMigrationRevisionMetadata
		var metadata, raw []byte
		var digest string
		if err := rows.Scan(&physical.ID, &physical.Kind, &physical.EntityID, &physical.Version, &physical.Revision,
			&metadata, &raw, &digest); err != nil {
			return nil, fmt.Errorf("scan MySQL migration workflow revision: %w", err)
		}
		if err := json.Unmarshal(metadata, &wrapper); err != nil || physical != wrapper || physical.Kind != "workflow" ||
			physical.EntityID != workflow.ID || physical.ID == "" || strings.TrimSpace(physical.ID) != physical.ID || seen[physical.ID] {
			return nil, errors.New("physical and packed MySQL workflow revision identities conflict")
		}
		meta, definition, err := decodeMySQLMigrationDefinition(raw, digest, "definition_revisions.payload.payload")
		if err != nil || meta.ID != workflow.ID || meta.Revision != physical.Revision || meta.Version != physical.Version {
			return nil, errors.New("MySQL workflow revision conflicts with its frozen definition")
		}
		origin, err := mysqlMigrationWorkflowOrigin(projectID, meta)
		if err != nil || !mysqlMigrationHistoryMatches(workflow.Origin, origin) {
			return nil, errors.New("MySQL workflow revision has conflicting or cross-project scope")
		}
		seen[physical.ID] = true
		revisions = append(revisions, MySQLMigrationRevision{ID: physical.ID, Origin: origin, Definition: definition})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read MySQL migration workflow revisions: %w", err)
	}
	return revisions, nil
}
