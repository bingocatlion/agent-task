// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"

	"github.com/gocql/gocql"
)

func TestCutoverExecutionAuthorityKeepsOrdinaryRunActors(t *testing.T) {
	const project, dispatch = "ordinary-project", "native-root"
	id, err := RunIDForDispatch(project, dispatch)
	if err != nil {
		t.Fatal(err)
	}
	run := domain.Run{ID: id, ExecutionContext: domain.TelemetryContext{RunID: id, ProjectID: project, ResponsibleUserID: 5},
		Nodes: map[string]*domain.NodeRun{"approved": {Approval: &domain.NodeApproval{UserID: 7}}}}
	marshal := func(value any) []byte {
		t.Helper()
		raw, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	decision := fixedNativeApprovalEvidence{Decision: &fixedNativeApprovalDecision{Approver: domain.NodeApproval{UserID: 11}}}
	native := func(run domain.Run, imported []byte, approval fixedNativeApprovalEvidence) ScyllaMySQLReverseNativeRow {
		return ScyllaMySQLReverseNativeRow{
			Columns: []string{`"command_state"`, `"command_id"`, `"project_id"`, `"dispatch_key"`,
				`"run_payload"`, `"mysql_dispatch_origin"`, `"native_approval"`},
			Cells: [][]byte{[]byte(commandActive), []byte(id[len(runIDPrefix):]), []byte(project), []byte(dispatch),
				marshal(run), imported, marshal(approval)},
		}
	}
	keys := newCutoverFamilyDependencies()
	if err := keys.captureOrdinary(native(run, nil, decision), false); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(keys.accounts, map[int64]bool{5: true, 7: true, 11: true}) || !reflect.DeepEqual(keys.projects, map[string]bool{project: true}) {
		t.Fatal("ordinary authority lost its owner, historical approver or current decision actor")
	}
	keys = newCutoverFamilyDependencies()
	if err := keys.captureOrdinary(native(run, []byte("approved MySQL alias"), decision), false); err != nil || len(keys.accounts) != 0 {
		t.Fatalf("ordinary authority claimed an imported alias: %v", err)
	}
	if err := keys.captureOrdinary(native(run, nil, fixedNativeApprovalEvidence{}), false); err != nil || len(keys.accounts) != 2 {
		t.Fatalf("a pending gate supplied a fictitious approver: %v", err)
	}
	run.ExecutionContext.ProjectID = "different-project"
	if err := keys.captureOrdinary(native(run, nil, decision), false); !errors.Is(err, errCutoverFamilyReturnDependencies) {
		t.Fatalf("mismatched source command project was accepted: %v", err)
	}
}

func TestCutoverExecutionAuthorityMergesScopesAndRejectsConflicts(t *testing.T) {
	shared := executionstorage.ScyllaMySQLFamilyProject{ID: "shared", OwnerID: 2, Members: []domain.ProjectMember{{UserID: 3, Role: domain.ProjectRoleMember}}}
	owner := executionstorage.ScyllaMySQLFamilyAccount{ID: 2, CanonicalName: "owner", State: accountActive}
	family := executionstorage.ScyllaMySQLFamilyDependencies{
		Projects: []executionstorage.ScyllaMySQLFamilyProject{shared}, Accounts: []executionstorage.ScyllaMySQLFamilyAccount{owner},
	}
	ordinary := executionstorage.ScyllaMySQLFamilyDependencies{
		Projects: []executionstorage.ScyllaMySQLFamilyProject{{ID: "ordinary", OwnerID: 5}, shared},
		Accounts: []executionstorage.ScyllaMySQLFamilyAccount{owner, {ID: 5, CanonicalName: "ordinary", State: accountActive}},
	}
	prior := domain.WorkflowDefinition{ID: "workflow", ProjectID: shared.ID, Version: 1, Revision: 1,
		Nodes: []domain.WorkflowNode{{ID: "proof", Type: "script", Script: "printf original"}}}
	newer := prior
	newer.Revision = 2
	dependencies, workflows, err := mergeCutoverExecutionAuthority(family, ordinary, []domain.WorkflowDefinition{prior},
		[]domain.WorkflowDefinition{newer, prior})
	if err != nil || len(dependencies.Projects) != 2 || dependencies.Projects[0].ID != "ordinary" ||
		len(dependencies.Accounts) != 2 || dependencies.Accounts[0] != owner || len(workflows) != 2 ||
		workflows[0].Revision != 1 || workflows[1].Revision != 2 {
		t.Fatalf("combined authority lost a scope or revision: %v", err)
	}
	ordinary.Accounts[1].CanonicalName = owner.CanonicalName
	if _, _, err := mergeCutoverExecutionAuthority(family, ordinary, nil, nil); err == nil {
		t.Fatal("combined roster accepted the same historical login for different accounts")
	}
	ordinary.Accounts[1].CanonicalName = "ordinary"
	ordinary.Projects[1].Members = []domain.ProjectMember{{UserID: 3, Role: domain.ProjectRoleViewer}}
	if _, _, err := mergeCutoverExecutionAuthority(family, ordinary, nil, nil); err == nil {
		t.Fatal("combined roster accepted conflicting project membership")
	}
	ordinary.Projects[1] = shared
	conflict := prior
	conflict.Nodes = slices.Clone(prior.Nodes)
	conflict.Nodes[0].Script = "printf conflicting"
	if _, _, err := mergeCutoverExecutionAuthority(family, ordinary, []domain.WorkflowDefinition{prior}, []domain.WorkflowDefinition{conflict}); err == nil {
		t.Fatal("combined roster accepted conflicting definitions for one frozen workflow revision")
	}
}

func TestCutoverExecutionReturnRequiresCompleteOrdinaryHistory(t *testing.T) {
	ready := MySQLScyllaCutoverOrdinaryProjectionReceipt{ImportedCommands: 6, FamilyCommands: 2, RunnerTimelineRuns: 3,
		SealedCommands: 1, ProjectedSeals: 1, DeletedCommands: 1, ProjectedDeletions: 1}
	if err := checkCutoverExecutionReturnReady(ready); err != nil {
		t.Fatalf("settled execution inventory was rejected: %v", err)
	}
	for _, test := range []struct {
		name   string
		change func(*MySQLScyllaCutoverOrdinaryProjectionReceipt)
	}{
		{"unsettled", func(r *MySQLScyllaCutoverOrdinaryProjectionReceipt) { r.UnsettledCommands = 1 }},
		{"missing Runner evidence", func(r *MySQLScyllaCutoverOrdinaryProjectionReceipt) { r.RunnerDeferredRuns = 1 }},
		{"sealed reservation without its clock", func(r *MySQLScyllaCutoverOrdinaryProjectionReceipt) { r.ProjectedSeals = 0 }},
		{"deleted reservation without its dispatch row", func(r *MySQLScyllaCutoverOrdinaryProjectionReceipt) { r.ProjectedDeletions = 0 }},
		{"abandoned reservation", func(r *MySQLScyllaCutoverOrdinaryProjectionReceipt) { r.AbandonedCommands = 1 }},
	} {
		t.Run(test.name, func(t *testing.T) {
			incomplete := ready
			test.change(&incomplete)
			if err := checkCutoverExecutionReturnReady(incomplete); err == nil {
				t.Fatal("combined write accepted an incomplete archive")
			}
		})
	}
}

func TestCutoverOrdinarySealClockBindsNativeOperation(t *testing.T) {
	const project, key = "sealed-project", "cancelled-before-run"
	id, err := runIDForCommand(project, key)
	if err != nil {
		t.Fatal(err)
	}
	address := id[len(runIDPrefix):]
	op := gocql.UUID{1, 2, 3}
	row := ScyllaMySQLReverseNativeRow{
		Columns: []string{`"project_id"`, `"dispatch_key"`, `"command_id"`, `"command_state"`, `"operation_id"`, `"command_version"`,
			`"lease_generation"`, `"lease_until_ms"`},
		Cells: [][]byte{[]byte(project), []byte(key), []byte(address), []byte(commandSealed), op[:], binary.BigEndian.AppendUint64(nil, 1),
			binary.BigEndian.AppendUint64(nil, 0), binary.BigEndian.AppendUint64(nil, 0)},
	}
	deps := newCutoverFamilyDependencies()
	seals := make(map[string]gocql.UUID)
	if err := captureCutoverOrdinarySeal(row, seals, &deps); err != nil || seals[address] != op || !deps.projects[project] {
		t.Fatalf("failed to bind the native sealed command and its project: %v", err)
	}
	clock := cutoverOrdinarySealClock{Address: address, Operation: op, WriteMicros: time.Date(2026, 12, 18, 1, 2, 3, 123456000, time.UTC).UnixMicro()}
	digest, err := bindCutoverOrdinarySealClocks([]cutoverOrdinarySealClock{clock}, seals)
	if err != nil || len(digest) != 64 {
		t.Fatalf("could not bind the exact CQL write time: %v", err)
	}
	changed := clock
	changed.WriteMicros++
	if altered, err := bindCutoverOrdinarySealClocks([]cutoverOrdinarySealClock{changed}, seals); err != nil || digest == altered {
		t.Fatal("a microsecond edit did not alter the seal evidence digest")
	}
	changed.Operation[0]++
	if _, err := bindCutoverOrdinarySealClocks([]cutoverOrdinarySealClock{changed}, seals); !errors.Is(err, errCutoverOrdinarySealClock) {
		t.Fatalf("accepted the write time of a different operation: %v", err)
	}
	if _, err := bindCutoverOrdinarySealClocks(nil, seals); !errors.Is(err, errCutoverOrdinarySealClock) {
		t.Fatalf("accepted a native seal without its write time: %v", err)
	}
}
