// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"agentflow/internal/domain"
	"agentflow/internal/workflowstore"
)

func TestMySQLFamilyWorkflowRequiresApprovedRevision(t *testing.T) {
	approved := domain.WorkflowDefinition{
		ID: "approval-loop", ProjectID: "project-a", Name: "Approved LOOP",
		Version: 2, Revision: 3, PublishedRevision: 3, Status: "published",
		Nodes: []domain.WorkflowNode{{ID: "approval", Type: "gate"}},
	}
	newer := approved
	newer.Revision++
	newer.Name = "Later LOOP"
	wrongScope := approved
	wrongScope.ProjectID = "project-b"
	modified := approved
	modified.Name = "Edited approved LOOP"
	generic := workflowstore.NormalizeGeneric(approved)
	legacyTemplate := generic
	legacyTemplate.Generic = false

	for _, test := range []struct {
		name               string
		expected           domain.WorkflowDefinition
		projectHead        *domain.WorkflowDefinition
		genericHead        *domain.WorkflowDefinition
		history            *domain.WorkflowDefinition
		invalidHeadVersion bool
		invalidHistoryID   bool
		duplicateHistory   bool
		wantRejection      string
	}{
		{name: "exact project head", expected: approved, projectHead: &approved},
		{name: "later head with approved history", expected: approved, projectHead: &newer, history: &approved},
		{name: "history survives missing head", expected: approved, history: &approved},
		{name: "legacy template flag", expected: generic, genericHead: &legacyTemplate},
		{name: "later head without approved history", expected: approved, projectHead: &newer, wantRejection: "no exact head or history"},
		{name: "head from another project", expected: approved, projectHead: &wrongScope, history: &approved, wantRejection: "head scope"},
		{name: "modified exact head", expected: approved, projectHead: &modified, history: &approved, wantRejection: "head definition"},
		{name: "head metadata drift", expected: approved, projectHead: &approved, invalidHeadVersion: true, wantRejection: "head metadata"},
		{name: "project head shadows generic", expected: generic, projectHead: &approved, genericHead: &legacyTemplate, wantRejection: "conflicting project workflow and generic template"},
		{name: "generic shadows project head", expected: approved, projectHead: &approved, genericHead: &legacyTemplate, wantRejection: "conflicting project workflow and generic template"},
		{name: "generic template exposes another scope", expected: generic, genericHead: &wrongScope, wantRejection: "candidate workflow revision differs from the approved archive"},
		{name: "history metadata drift", expected: approved, projectHead: &approved, history: &approved, invalidHistoryID: true, wantRejection: "history metadata"},
		{name: "history content drift", expected: approved, projectHead: &approved, history: &modified, wantRejection: "history definition"},
		{name: "duplicate physical history", expected: approved, history: &approved, duplicateHistory: true, wantRejection: "duplicate history"},
	} {
		t.Run(test.name, func(t *testing.T) {
			// These queries use portable SQL. The migration fixture separately
			// exercises MySQL locking and the complete authenticated handoff.
			db, err := sql.Open("sqlite", ":memory:")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = db.Close() })
			ctx := t.Context()
			tx, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback()
			exec := func(query string, args ...any) {
				t.Helper()
				if _, err := tx.ExecContext(ctx, query, args...); err != nil {
					t.Fatal(err)
				}
			}
			marshal := func(value any) []byte {
				t.Helper()
				data, err := json.Marshal(value)
				if err != nil {
					t.Fatal(err)
				}
				return data
			}
			exec(`CREATE TABLE workflows (id TEXT PRIMARY KEY, version INTEGER, revision INTEGER, status TEXT, payload BLOB)`)
			exec(`CREATE TABLE generic_templates (id TEXT PRIMARY KEY, payload BLOB)`)
			exec(`CREATE TABLE definition_revisions (id TEXT PRIMARY KEY, entity_id TEXT, kind TEXT, version INTEGER, revision INTEGER, payload BLOB)`)
			if head := test.projectHead; head != nil {
				version := head.Version
				if test.invalidHeadVersion {
					version++
				}
				exec(`INSERT INTO workflows VALUES (?, ?, ?, ?, ?)`, head.ID, version, head.Revision, head.Status, marshal(head))
			}
			if head := test.genericHead; head != nil {
				exec(`INSERT INTO generic_templates VALUES (?, ?)`, head.ID, marshal(workflowstore.GenericTemplate{Workflow: *head}))
			}
			if previous := test.history; previous != nil {
				history := domain.DefinitionRevision{
					ID: "history-1", EntityID: previous.ID, Kind: "workflow",
					Version: previous.Version, Revision: previous.Revision, Payload: marshal(previous),
				}
				if test.invalidHistoryID {
					history.ID = "wrong-history"
				}
				exec(`INSERT INTO definition_revisions VALUES (?, ?, ?, ?, ?, ?)`,
					"history-1", history.EntityID, history.Kind, history.Version, history.Revision, marshal(history))
				if test.duplicateHistory {
					history.ID = "history-2"
					exec(`INSERT INTO definition_revisions VALUES (?, ?, ?, ?, ?, ?)`,
						history.ID, history.EntityID, history.Kind, history.Version, history.Revision, marshal(history))
				}
			}
			err = checkMySQLScyllaFamilyWorkflows(ctx, tx, []domain.WorkflowDefinition{test.expected})
			if test.wantRejection != "" {
				if !errors.Is(err, errMySQLFamilyWorkflow) || !strings.HasSuffix(err.Error(), test.wantRejection) {
					t.Fatalf("expected workflow authority rejection %q, got %v", test.wantRejection, err)
				}
			} else if err != nil {
				t.Fatalf("valid frozen workflow was rejected: %v", err)
			}
		})
	}
}
