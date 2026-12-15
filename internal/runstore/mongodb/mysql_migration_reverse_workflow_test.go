// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"encoding/json"
	"slices"
	"testing"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
)

func TestMongoReverseRunWorkflowRequiresExactFrozenRevision(t *testing.T) {
	const workflowID, runID = "frozen-workflow", "candidate-run"
	frozen := domain.WorkflowDefinition{
		ID: workflowID, Name: "Frozen workflow", Version: 1, Revision: 2, Status: "published",
		Nodes: []domain.WorkflowNode{
			{ID: "build", Name: "Build", Type: "command", Command: "make build"},
			{ID: "verify", Name: "Verify", Type: "script", ScriptLanguage: "shell", Script: "make verify"},
		},
	}
	raw, err := json.Marshal(frozen)
	if err != nil {
		t.Fatal(err)
	}
	original := executionstorage.MySQLMongoProjectSnapshot{
		Workflows: []executionstorage.MySQLMongoWorkflowAnchor{{
			Evidence:  executionstorage.MySQLMigrationWorkflowEvidence{ID: workflowID},
			Revisions: []executionstorage.MySQLMongoWorkflowRevision{{ID: "frozen-rev", Definition: raw}},
		}},
	}
	normalized := frozen
	normalized.SandboxProfileID = domain.PlatformDefaultSandboxID
	normalized.Edges = []domain.WorkflowEdge{}
	normalized.Nodes = slices.Clone(frozen.Nodes)
	normalized.Nodes[0].Type = "script"
	normalized.Nodes[0].ScriptLanguage = "shell"
	normalized.Nodes[0].Script = "make build"
	normalized.Nodes[0].Command = ""

	changedGraph := normalized
	changedGraph.Edges = []domain.WorkflowEdge{{ID: "new-edge", Source: "build", Target: "verify", When: "success"}}
	changedSandbox := normalized
	changedSandbox.SandboxProfileID = "custom-sandbox"
	const nativeFormat = executionstorage.MongoMySQLReverseNativeIssueFormat
	for _, tc := range []struct {
		name        string
		format      int
		receiptRun  string
		snapshot    domain.WorkflowDefinition
		wantBinding bool
	}{
		{"native v3 uses normalized frozen definition", nativeFormat, runID, normalized, true},
		{"native v3 rejects changed graph", nativeFormat, runID, changedGraph, false},
		{"native v3 rejects changed sandbox profile", nativeFormat, runID, changedSandbox, false},
		{"ordinary v3 Run requires raw definition", nativeFormat, "other-run", normalized, false},
		{"legacy v1 accepts raw definition", 0, "", frozen, true},
		{"legacy v1 rejects normalized definition", 0, "", normalized, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			codec := newMongoReverseCodec(nil, original, tc.format)
			if tc.receiptRun != "" {
				codec.issueHistory = &mongoReverseIssueHistory{byRun: map[string]*mongoReverseIssueReceipt{
					tc.receiptRun: {receipt: issueDispatchReceipt{RunID: tc.receiptRun}},
				}}
			}
			run := domain.Run{ID: runID, WorkflowID: workflowID, WorkflowSnapshot: tc.snapshot}
			if err := codec.checkRunWorkflow(run); (err == nil) != tc.wantBinding {
				t.Fatalf("frozen workflow binding accepted=%t, want %t (error=%v)", err == nil, tc.wantBinding, err)
			}
		})
	}
}
