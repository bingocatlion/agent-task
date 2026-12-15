// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"

	"github.com/gocql/gocql"
)

var errMySQLScyllaAnchors = errors.New("ScyllaDB project permissions or history anchors differ from the frozen MySQL proof")

type mySQLScyllaAnchors struct {
	project    executionstorage.MySQLMigrationProjectEvidence
	references []byte
	accounts   []executionstorage.MySQLMongoAccountAnchor
	workflows  map[string]executionstorage.MySQLMongoWorkflowAnchor
	issueID    string
}

func mySQLTuple(raw []byte, fields ...any) error {
	var tuple []json.RawMessage
	if err := json.Unmarshal(raw, &tuple); err != nil || len(tuple) != len(fields) {
		return errMySQLRunImportInvalid
	}
	for i := range fields {
		if err := json.Unmarshal(tuple[i], fields[i]); err != nil {
			return errMySQLRunImportInvalid
		}
	}
	return nil
}

func readMySQLScyllaAnchors(rows []executionstorage.MySQLMongoProofRow) (mySQLScyllaAnchors, error) {
	a := mySQLScyllaAnchors{workflows: make(map[string]executionstorage.MySQLMongoWorkflowAnchor)}
	for _, row := range rows {
		switch row.Kind {
		case "project":
			if a.project.ID != "" || mySQLTuple(row.Encoded, &a.project, &a.references) != nil || a.project.ID != row.ID {
				return mySQLScyllaAnchors{}, errMySQLRunImportInvalid
			}
		case "account":
			var account executionstorage.MySQLMongoAccountAnchor
			if mySQLTuple(row.Encoded, &account) != nil || account.ID <= 0 || account.ID > maxAccountID {
				return mySQLScyllaAnchors{}, errMySQLRunImportInvalid
			}
			a.accounts = append(a.accounts, account)
		case "workflow":
			var workflow executionstorage.MySQLMongoWorkflowAnchor
			if mySQLTuple(row.Encoded, &workflow.Evidence, &workflow.Head) != nil ||
				workflow.Evidence.ID != row.ID || workflow.Evidence.Head == nil || a.workflows[row.ID].Evidence.ID != "" {
				return mySQLScyllaAnchors{}, errMySQLRunImportInvalid
			}
			a.workflows[row.ID] = workflow
		case "workflow_revision":
			var workflowID string
			var evidence executionstorage.MySQLMigrationRevision
			var created time.Time
			var wrapper []byte
			if mySQLTuple(row.Encoded, &workflowID, &evidence, &created, &wrapper) != nil || evidence.ID != row.ID {
				return mySQLScyllaAnchors{}, errMySQLRunImportInvalid
			}
			var payload struct{ Payload json.RawMessage }
			workflow := a.workflows[workflowID]
			if workflow.Evidence.ID == "" || json.Unmarshal(wrapper, &payload) != nil || len(payload.Payload) == 0 || created.IsZero() {
				return mySQLScyllaAnchors{}, errMySQLRunImportInvalid
			}
			workflow.Revisions = append(workflow.Revisions, executionstorage.MySQLMongoWorkflowRevision{
				ID: row.ID, Definition: payload.Payload, CreatedAt: created})
			a.workflows[workflowID] = workflow
		case "issue_scope":
			var project string
			if a.issueID != "" || row.ID == "" || mySQLTuple(row.Encoded, &project) != nil || project != a.project.ID {
				return mySQLScyllaAnchors{}, errMySQLRunImportInvalid
			}
			a.issueID = row.ID
		}
	}
	if a.project.ID == "" || len(a.workflows) == 0 {
		return mySQLScyllaAnchors{}, errMySQLRunImportInvalid
	}
	return a, nil
}

func (target *mySQLScyllaTarget) verifyAnchors(ctx context.Context, projectID string, rows []executionstorage.MySQLMongoProofRow) error {
	anchors, err := readMySQLScyllaAnchors(rows)
	if err != nil || anchors.project.ID != projectID {
		return errMySQLScyllaAnchors
	}
	keyspace := target.candidate.Administrator.Keyspace
	session := target.runs.session
	projects := ProjectsRepo{session: session, projects: qualifiedTable(keyspace, projectTable)}
	projectRow, found, err := projects.readRecord(ctx, projectID, true)
	if err != nil || !found {
		return errMySQLScyllaAnchors
	}
	project, err := projectRow.fullProject()
	var owner int64
	if anchors.project.OwnerUserID != nil {
		owner = *anchors.project.OwnerUserID
	}
	if err != nil || project.OwnerID != owner || len(project.Members) != len(anchors.project.Members) ||
		(project.ArchivedAt != nil) != anchors.project.Archived {
		return errMySQLScyllaAnchors
	}
	for i, member := range anchors.project.Members {
		if project.Members[i].UserID != member.UserID || project.Members[i].Role != member.Role {
			return errMySQLScyllaAnchors
		}
	}
	var workflowID any
	if project.WorkflowID != "" {
		workflowID = project.WorkflowID
	}
	references, err := json.Marshal(map[string]any{"id": project.ID, "archivedAt": project.ArchivedAt,
		"workflowId": workflowID, "sopBindings": project.SOPBindings, "sopPlaybooks": project.SOPPlaybooks})
	if err != nil || !sameMySQLScyllaJSON(references, anchors.references) {
		return errMySQLScyllaAnchors
	}
	accounts := AccountsRepo{session: session, table: qualifiedTable(keyspace, accountsTable)}
	for _, account := range anchors.accounts {
		row, err := accounts.readAccount(ctx, account.ID, false)
		active := row.state == accountActive
		if err != nil || active != account.Exists || active &&
			(artifactDigest([]byte(row.profile.LoginName)) != account.LoginSHA256 || row.profile.PlatformRole != account.PlatformRole.String) {
			return errMySQLScyllaAnchors
		}
	}
	workflows := WorkflowsRepo{session: session, authority: qualifiedTable(keyspace, workflowTable)}
	for _, workflow := range anchors.workflows {
		if err := verifyMySQLScyllaWorkflow(ctx, &workflows, projectID, workflow); err != nil {
			return err
		}
	}
	if anchors.issueID != "" {
		issues := IssuesRepo{session: session, authority: qualifiedTable(keyspace, issueContentTable), deletionEnabled: true}
		issue, found, err := issues.issueRecord(ctx, anchors.issueID, issuePayload)
		if err != nil || !found || issue.project != projectID || issue.deletionState != "" {
			return errMySQLScyllaAnchors
		}
		if _, err := issue.issue(); err != nil {
			return errMySQLScyllaAnchors
		}
	}
	return nil
}

func verifyMySQLScyllaWorkflow(ctx context.Context, repo *WorkflowsRepo, projectID string, source executionstorage.MySQLMongoWorkflowAnchor) error {
	heads, err := repo.heads(ctx, source.Evidence.ID)
	head := heads.effective()
	if err != nil || !head.live() || head.generic || head.project != projectID || !sameMySQLScyllaJSON(head.payload, source.Head) {
		return errMySQLScyllaAnchors
	}
	definition, err := head.definition()
	if err != nil || definition.Version != source.Evidence.Head.Version || definition.Revision != source.Evidence.Head.Revision ||
		len(source.Revisions) != len(source.Evidence.Revisions) {
		return errMySQLScyllaAnchors
	}
	expected := make(map[int]bool, len(source.Revisions))
	for i, revision := range source.Revisions {
		evidence := source.Evidence.Revisions[i]
		key := evidence.Definition.Revision
		if revision.ID != evidence.ID || key <= 0 || expected[key] {
			return errMySQLScyllaAnchors
		}
		row, err := repo.row(ctx, head.id, false, key)
		var wf domain.WorkflowDefinition
		if err != nil || !matchesWorkflowHistory(row, head) || !time.Unix(0, row.updatedNS).Equal(revision.CreatedAt) ||
			json.Unmarshal(row.payload, &wf) != nil || !row.validDefinition(wf) || wf.Version != evidence.Definition.Version ||
			!sameMySQLScyllaJSON(row.payload, revision.Definition) {
			return errMySQLScyllaAnchors
		}
		expected[key] = true
	}
	query := "SELECT revision_key,generation FROM " + repo.authority +
		" WHERE workflow_id=? AND generic=false AND revision_key>0 AND revision_key<?"
	rows := repo.session.QueryWithContext(ctx, query, head.id, head.revision).Consistency(gocql.LocalQuorum).PageSize(32).Iter()
	var key int
	var generation int64
	for rows.Scan(&key, &generation) {
		if generation == head.generation {
			if !expected[key] {
				return errors.Join(errMySQLScyllaAnchors, rows.Close())
			}
			delete(expected, key)
		}
	}
	if err := rows.Close(); err != nil || len(expected) != 0 {
		return errMySQLScyllaAnchors
	}
	return nil
}

func sameMySQLScyllaJSON(a, b []byte) bool {
	canonical := func(raw []byte) ([]byte, error) {
		var value any
		decoder := json.NewDecoder(bytes.NewReader(raw))
		decoder.UseNumber()
		if !json.Valid(raw) || decoder.Decode(&value) != nil {
			return nil, errMySQLRunImportInvalid
		}
		return json.Marshal(value)
	}
	left, err := canonical(a)
	right, otherErr := canonical(b)
	return err == nil && otherErr == nil && bytes.Equal(left, right)
}
