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

func TestCutoverFamilyWorkflowSeparatesDeletionControlsFromRevisions(t *testing.T) {
	open := workflowDeletionRecord{version: 1, phase: workflowDeleteOpen, workflowDeletionTicket: workflowDeletionTicket{
		id: "family-workflow", operation: newFixedRunTestOp(t),
	}}
	deleted := workflowDeletionRecord{version: 3, phase: workflowDeleteCommitted, workflowDeletionTicket: workflowDeletionTicket{
		id: open.id, operation: newFixedRunTestOp(t), sequence: 2, generation: 1, revision: 5, project: "project", openEpoch: 2,
	}}
	active := deleted
	active.phase, active.version = workflowDeleteFrozen, active.sequence
	for _, test := range []struct {
		name    string
		record  workflowDeletionRecord
		key     int
		generic bool
		valid   bool
	}{
		{"open control created on workflow write", open, workflowDeleteControlKey, false, true},
		{"terminal control", deleted, workflowDeleteControlKey, false, true},
		{"terminal deletion receipt", deleted, deleted.receiptKey(), false, true},
		{"wrong receipt key", deleted, deleted.receiptKey() - 1, false, false},
		{"generic deletion control", open, workflowDeleteControlKey, true, false},
		{"unsettled operation", active, workflowDeleteControlKey, false, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			record, err := test.record.row(test.key)
			if err != nil {
				t.Fatal(err)
			}
			var generic byte
			if test.generic {
				generic = 1
			}
			row := ScyllaMySQLReverseNativeRow{Columns: []string{`"workflow_id"`, `"generic"`, `"deleted"`, `"operation_id"`,
				`"revision_key"`, `"row_version"`, `"generation"`, `"revision"`, `"project_id"`, `"payload"`},
				Cells: [][]byte{[]byte(record.id), {generic}, {0}, record.op[:], binary.BigEndian.AppendUint32(nil, uint32(int32(record.key))),
					binary.BigEndian.AppendUint64(nil, uint64(record.version)), binary.BigEndian.AppendUint64(nil, uint64(record.generation)),
					binary.BigEndian.AppendUint32(nil, uint32(record.revision)), []byte(record.project), record.payload}}
			_, present, err := cutoverFamilyWorkflowDefinition(row)
			if present || test.valid && err != nil || !test.valid && !errors.Is(err, errCutoverFamilyWorkflow) {
				t.Fatalf("deletion control wrongly projected or classified: present=%v, err=%v", present, err)
			}
		})
	}
}
