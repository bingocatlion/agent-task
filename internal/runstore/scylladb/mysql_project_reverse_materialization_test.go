// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"strings"
	"testing"

	"agentflow/internal/executionstorage"
	"agentflow/internal/issuestore"
)

func TestScyllaRunnerHistoryMaterializationRefusesUnrepresentableRunTime(t *testing.T) {
	result, err := projectScyllaMySQLRunnerHistory(ScyllaMySQLReconciliationPlan{
		RunTimePrecisionGaps: map[string]int{"runs.created_at": 1},
	}, scyllaReconciliationEvidence{})
	if err == nil || !strings.Contains(err.Error(), "authoritative Run timestamps") || len(result.Rows) != 0 {
		t.Fatalf("Runner reconciliation proceeded with unrepresentable Run authority: %+v %v", result, err)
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
