// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"slices"
	"testing"
	"time"

	"agentflow/internal/domain"
)

func TestCutoverFamilyWorkflowKeepsArchivedRevision(t *testing.T) {
	created := time.Date(2026, 1, 10, 12, 0, 0, 0, time.UTC)
	base := domain.WorkflowDefinition{ID: "child-flow", ProjectID: "project", Version: 1, Revision: 3,
		Status: "published", PublishedRevision: 3, AutoSelectSandbox: true, CreatedAt: created, UpdatedAt: created,
		Nodes: []domain.WorkflowNode{{ID: "work", Type: "script", Script: "printf original"}}}
	raw, err := json.Marshal(base)
	if err != nil {
		t.Fatal(err)
	}
	column := func(value uint64) []byte { return binary.BigEndian.AppendUint64(nil, value) }
	row := ScyllaMySQLReverseNativeRow{
		Columns: []string{`"workflow_id"`, `"generic"`, `"deleted"`, `"operation_id"`, `"revision_key"`,
			`"row_version"`, `"generation"`, `"revision"`, `"project_id"`, `"payload"`},
		Cells: [][]byte{[]byte(base.ID), {0}, {0}, {1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0},
			column(3), column(6), column(1), column(3), []byte(base.ProjectID), raw},
	}
	history, found, err := cutoverFamilyWorkflowDefinition(row)
	if err != nil || !found || history.Revision != 3 {
		t.Fatalf("archived workflow revision could not be decoded: %v", err)
	}
	snapshot := base
	snapshot.SandboxProfileID, snapshot.AutoSelectSandbox = "resolved-parent-sandbox", false
	snapshot.Nodes = slices.Clone(base.Nodes)
	run := domain.Run{WorkflowSnapshot: snapshot, ExecutionContext: domain.TelemetryContext{ProjectID: "project", ParentRunID: "root"}}
	if !matchesFamilyWorkflowRun(history, run) {
		t.Fatal("legitimate child sandbox binding displaced the archive revision")
	}
	run.WorkflowSnapshot.Nodes[0].Script = "printf changed"
	if matchesFamilyWorkflowRun(history, run) {
		t.Fatal("a changed graph was accepted as the same historical revision")
	}
	run.WorkflowSnapshot.Nodes[0].Script = base.Nodes[0].Script
	run.ExecutionContext.ProjectID = "other-project"
	if matchesFamilyWorkflowRun(history, run) {
		t.Fatal("a private historical definition was accepted in another project")
	}
	row.Cells[4] = column(4)
	if _, _, err := cutoverFamilyWorkflowDefinition(row); !errors.Is(err, errCutoverFamilyWorkflow) {
		t.Fatalf("expected refusal of conflicting wire and payload revisions: %v", err)
	}
}
