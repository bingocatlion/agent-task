// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"database/sql"
	"maps"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/issuestore"

	"github.com/gocql/gocql"
)

func TestScyllaRunnerHistoryMaterializationRefusesUnrepresentableRunTime(t *testing.T) {
	result, err := projectScyllaMySQLRunnerHistory(ScyllaMySQLReconciliationPlan{
		RunTimePrecisionGaps: map[string]int{"runs.created_at": 1},
	}, scyllaReconciliationEvidence{})
	if err == nil || !strings.Contains(err.Error(), "authoritative Run timestamps") || len(result.Rows) != 0 {
		t.Fatalf("Runner reconciliation proceeded with unrepresentable Run authority: %+v %v", result, err)
	}
}

func TestScyllaRunnerHistorySettledProjectionBindsExactNativeTimes(t *testing.T) {
	created := time.Unix(1700000000, 123456789).UTC()
	item := scyllaReconciliationRun{
		run: domain.Run{ID: "settled-run", Status: "succeeded", CreatedAt: created, UpdatedAt: created.Add(time.Second),
			QueueEnteredAt: created, WorkspaceCleanedAt: created.Truncate(time.Microsecond).Add(time.Second),
			Events: []domain.RunEvent{{Timestamp: created}}, Artifacts: []domain.Artifact{{CreatedAt: created}},
		},
		script:   fixedNativeScriptEvidence{Result: &fixedNativeScriptResult{RunnerAttempt: 1}},
		approval: &fixedNativeApprovalEvidence{Decision: &fixedNativeApprovalDecision{}},
		cleanup:  fixedNativeCleanupEvidence{Receipt: &fixedNativeCleanupReceipt{}},
		spans:    []scyllaReverseScriptSpan{{}},
	}
	gaps := map[string]int{"runs.created_at": 1, "runs.updated_at": 1, "runs.queue_entered_at": 1,
		"run_dispatch_keys.created_at": 1, "run_events.ts": 1, "run_artifacts.created_at": 1}
	plan := ScyllaMySQLReconciliationPlan{RunTimePrecisionGaps: gaps, NativeCleanupReceipts: 1, NodeApprovals: 1}
	evidence := scyllaReconciliationEvidence{runs: map[string]scyllaReconciliationRun{item.run.ID: item}}
	if !evidence.exactSettledProjection(plan) {
		t.Fatal("refused the exact SQL projection of a settled native Run")
	}
	delete(plan.RunTimePrecisionGaps, "run_artifacts.created_at")
	if evidence.exactSettledProjection(plan) {
		t.Fatal("accepted an incomplete timestamp projection")
	}
	plan.RunTimePrecisionGaps["run_artifacts.created_at"] = 1
	changed := item
	changed.cleanup.Receipt = nil
	evidence.runs[item.run.ID] = changed
	if evidence.exactSettledProjection(plan) {
		t.Fatal("accepted a settled Run without its archived cleanup result")
	}
	changed = item
	changed.spans = append([]scyllaReverseScriptSpan{}, item.spans...)
	changed.spans = append(changed.spans, scyllaReverseScriptSpan{})
	evidence.runs[item.run.ID] = changed
	if evidence.exactSettledProjection(plan) {
		t.Fatal("accepted a multi-attempt Run through the single-attempt proof")
	}
}

func TestScyllaRunnerHistoryCheckpointProjectionBindsExactNativeTimes(t *testing.T) {
	created := time.Unix(1700000000, 123456789).UTC()
	exact := created.Truncate(time.Microsecond)
	item := scyllaReconciliationRun{
		run: domain.Run{ID: "checkpoint-run", CreatedAt: created, UpdatedAt: created.Add(time.Second),
			QueueEnteredAt: created, WorkspaceCleanedAt: exact.Add(time.Second),
			Events:    []domain.RunEvent{{Timestamp: exact}, {Timestamp: created}},
			Artifacts: []domain.Artifact{{CreatedAt: created}},
		},
		approval: &fixedNativeApprovalEvidence{},
		cleanup:  fixedNativeCleanupEvidence{Receipt: &fixedNativeCleanupReceipt{}},
	}
	evidence := scyllaReconciliationEvidence{
		runs: map[string]scyllaReconciliationRun{item.run.ID: item},
		checkpoints: reverseCheckpointInventory{
			runs:   map[string]bool{item.run.ID: true},
			bodies: map[gocql.UUID]*reverseCheckpointBody{{1}: {runID: item.run.ID, current: true}},
		},
	}
	gaps := map[string]int{"runs.created_at": 1, "runs.updated_at": 1, "runs.queue_entered_at": 1,
		"run_dispatch_keys.created_at": 1, "run_events.ts": 1, "run_artifacts.created_at": 1}
	plan := ScyllaMySQLReconciliationPlan{RunTimePrecisionGaps: maps.Clone(gaps), RejectedCheckpoints: 1, CurrentCheckpoints: 1}
	if !evidence.exactCheckpointProjection(plan) {
		t.Fatal("refused the exact SQL projection of authenticated checkpoint history")
	}
	plan.RunTimePrecisionGaps["runs.workspace_cleaned_at"] = 1
	if evidence.exactCheckpointProjection(plan) {
		t.Fatal("accepted a precision difference absent from the native history")
	}
	delete(plan.RunTimePrecisionGaps, "runs.workspace_cleaned_at")
	plan.RunTimePrecisionGaps["run_events.ts"] = 2
	evidence.runs["other-run"] = scyllaReconciliationRun{run: domain.Run{Events: []domain.RunEvent{{Timestamp: created}}}}
	if evidence.exactCheckpointProjection(plan) {
		t.Fatal("accepted an exact time difference borrowed from non-checkpoint history")
	}
	delete(evidence.runs, "other-run")
	plan.RunTimePrecisionGaps = maps.Clone(gaps)
	evidence.checkpoints.bodies[gocql.UUID{1}].current = false
	if evidence.exactCheckpointProjection(plan) {
		t.Fatal("accepted a record without its current approved checkpoint")
	}
	evidence.checkpoints.bodies[gocql.UUID{1}].current = true
	delete(evidence.checkpoints.runs, item.run.ID)
	if evidence.exactCheckpointProjection(plan) {
		t.Fatal("accepted a record without authenticated checkpoint linkage")
	}
	readback := ScyllaMySQLReconciliationPlan{RunTimePrecisionGaps: map[string]int{}}
	err := checkScyllaReconciliationDate(&readback, "runs.created_at", created, sql.NullTime{Time: exact.Add(time.Microsecond), Valid: true})
	if err == nil {
		t.Fatal("accepted a SQL creation instant rounded away from the audited projection")
	}
}

func TestScyllaRunnerHistoryMaterializationKeepsV3RunPrecisionProjection(t *testing.T) {
	plan := ScyllaMySQLReconciliationPlan{
		Source:     executionstorage.ScyllaMySQLReverseSourceProof{Format: executionstorage.ScyllaMySQLReverseNativeIssueFormat},
		PlanSHA256: "verified-v3-plan", RunTimePrecisionGaps: map[string]int{"runs.created_at": 1},
	}
	result, err := projectScyllaMySQLRunnerHistory(plan, scyllaReconciliationEvidence{})
	if err != nil || result.PlanSHA256 != plan.PlanSHA256 || len(result.Rows) != 0 {
		t.Fatalf("Runner reconciliation changed the verified v3 Run projection: %+v %v", result, err)
	}
	plan.Source.Format = executionstorage.ScyllaMySQLReverseIssueDispatchFormat
	if _, err := projectScyllaMySQLRunnerHistory(plan, scyllaReconciliationEvidence{}); err == nil {
		t.Fatal("v3 timestamp handling was applied to the baseline Issue format")
	}
}

func TestScyllaReconciliationMatchesOnlyPrivateIssueCommandWithItsReceipt(t *testing.T) {
	receipt := scyllaIssueDispatchReceipt{Intent: issuestore.DispatchIntent{
		ProjectID: "original-project", IssueID: "original-issue", Mode: "primary", Key: "resume",
	}}
	project, key := receipt.Intent.ProjectID, receipt.Intent.RunDispatchKey()
	want, err := runIDForCommand(project, key)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := scyllaReconciliationRunAddress(project, key, &receipt); err != nil || got != want {
		t.Fatalf("private Issue command differs from its receipt: %q %v", got, err)
	}
	if _, err := scyllaReconciliationRunAddress(project, key, nil); err == nil {
		t.Fatal("private command passed the public dispatch path")
	}
	if _, err := scyllaReconciliationRunAddress("other-project", key, &receipt); err == nil {
		t.Fatal("private command passed with a receipt from another project")
	}
	changed := receipt
	changed.Intent.Key = "different"
	if _, err := scyllaReconciliationRunAddress(project, key, &changed); err == nil {
		t.Fatal("private command passed with a different receipt")
	}
}
