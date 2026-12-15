// SPDX-License-Identifier: GPL-3.0-only

package engine

import (
	"strings"
	"testing"
	"time"

	"agentflow/internal/repo"
)

func TestApprovalWriteFailureRetainsPauseAndEditor(t *testing.T) {
	store, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	engine := leaseEngine(t, store, "decision-api")
	engine.ConfigureExecution("decision-api", "decision-host", time.Minute, false)
	run := leaseRun(t, store, "approval-rollback", "waiting", "waiting_approval")
	if _, err := store.RequestRunPause(run.ID); err != nil {
		t.Fatal(err)
	}
	if err := store.DB.Exec(
		"UPDATE runs SET workspace_editor_id = ?, workspace_edit_until = ? WHERE id = ?",
		17, time.Now().UTC().Add(time.Minute), run.ID).Error; err != nil {
		t.Fatal(err)
	}
	if err := store.DB.Exec(`CREATE TRIGGER reject_gate_write BEFORE UPDATE ON run_nodes
		WHEN NEW.run_id = 'approval-rollback'
		BEGIN SELECT RAISE(ABORT, 'gate write interrupted'); END`).Error; err != nil {
		t.Fatal(err)
	}
	before, ok := store.RunState(run.ID)
	if !ok {
		t.Fatal("run missing before approval")
	}

	// Use the same legacy entry point as a client that does not supply an
	// explicit node expectation.
	err = engine.ApproveAs(run.ID, "node", "", 17, "approver")
	if err == nil || !strings.Contains(err.Error(), "gate write interrupted") {
		t.Fatalf("expected the approval transaction to fail: %v", err)
	}
	after, ok := store.RunState(run.ID)
	if !ok || !after.PauseRequested || after.WorkspaceEditorID != 17 ||
		after.Revision != before.Revision || after.Nodes["node"].Status != "waiting_approval" ||
		len(after.Artifacts) != len(before.Artifacts) {
		t.Fatalf("failed approval left partial state: %+v", after)
	}
	if err := store.DB.Exec("DROP TRIGGER reject_gate_write").Error; err != nil {
		t.Fatal(err)
	}
	if err := engine.ApproveAs(run.ID, "node", "", 17, "approver"); err != nil {
		t.Fatal(err)
	}
	current, ok := store.RunState(run.ID)
	if !ok || current.PauseRequested || current.WorkspaceEditorID != 0 ||
		current.Nodes["node"].Status != "succeeded" || current.Nodes["node"].Approval == nil ||
		current.Nodes["node"].Approval.UserID != 17 || len(current.Artifacts) != len(before.Artifacts)+1 {
		t.Fatalf("replayed approval did not commit its complete state: %+v", current)
	}
}
