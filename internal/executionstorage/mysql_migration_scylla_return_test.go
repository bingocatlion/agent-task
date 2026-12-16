// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"testing"
	"time"

	"agentflow/migrations"
)

func TestScyllaMySQLReturnBindsNativeIssueStageAndRelease(t *testing.T) {
	source := ScyllaMySQLReverseSourceProof{Format: ScyllaMySQLReverseNativeIssueFormat}
	now := time.Date(2026, 12, 15, 1, 2, 3, 0, time.UTC)
	stage := ScyllaMySQLReverseCandidateReceipt{
		Kind: scyllaMySQLReverseStageKind, Version: ScyllaMySQLReverseNativeIssueFormat, Source: source,
		CandidateIdentitySHA256: "candidate", OriginalMySQLServerSHA256: "original", NativeSnapshotSHA256: "snapshot",
		SQLReleaseSHA256: scyllaMySQLReverseReleaseSHA(), NativeIssueSQLReleaseSHA256: scyllaMySQLNativeIssueReleaseSHA(),
		RequiresReconciliation: true, CompletedAt: now,
	}
	history := ScyllaMySQLReconciliationReceipt{
		Kind: scyllaMySQLReconciliationKind, Version: 1, Source: source, CandidateIdentitySHA256: stage.CandidateIdentitySHA256,
		NativeSnapshotSHA256: stage.NativeSnapshotSHA256, ReleaseSHA256: mysqlReverseHash(migrations.ExecutionMySQLScyllaReconciliationRelease),
		Rows: map[string]int{"runners": 1, "runner_tasks": 4, "runner_task_events": 4}, CompletedAt: now,
	}
	bind := func(stage ScyllaMySQLReverseCandidateReceipt, history ScyllaMySQLReconciliationReceipt) (ScyllaMySQLReturnReceipt, ScyllaMySQLReconciliationReceipt) {
		t.Helper()
		stageSHA, err := mysqlReverseReceiptSHA256(stage)
		if err != nil {
			t.Fatal(err)
		}
		history.VerifiedStageSHA256 = stageSHA
		historySHA, err := mysqlReverseReceiptSHA256(history)
		if err != nil {
			t.Fatal(err)
		}
		return ScyllaMySQLReturnReceipt{
			Binding: ScyllaMySQLReturnBinding{Source: stage.Source, CandidateIdentitySHA256: stage.CandidateIdentitySHA256,
				VerifiedStageSHA256: stageSHA, VerifiedReconciliationSHA256: historySHA},
			OriginalMySQLServerSHA256: stage.OriginalMySQLServerSHA256,
			NativeSnapshotSHA256:      stage.NativeSnapshotSHA256,
			DecidedAt:                 now,
		}, history
	}
	receipt, canonical := bind(stage, history)
	if !scyllaMySQLReturnMatchesHistory(receipt, stage, canonical) {
		t.Fatal("exact native Issue stage and Runner history did not match the return binding")
	}
	for _, version := range []int{1, 2} {
		withCheckpoints := history
		withCheckpoints.Version = version
		withCheckpoints.CheckpointVersion = scyllaCheckpointVersion
		withCheckpoints.CheckpointReleaseSHA256 = checkpointRelease(canonical.VerifiedStageSHA256).ReleaseSHA256
		blocked, bound := bind(stage, withCheckpoints)
		if scyllaMySQLReturnMatchesHistory(blocked, stage, bound) {
			t.Fatal("SQL 056 accepted an offline checkpoint history")
		}
	}
	missingRelease := stage
	missingRelease.NativeIssueSQLReleaseSHA256 = ""
	receipt, canonical = bind(missingRelease, history)
	if scyllaMySQLReturnMatchesHistory(receipt, missingRelease, canonical) {
		t.Fatal("native Issue return accepted jointly rehashed evidence without SQL 059")
	}
	wrongFormat := stage
	wrongFormat.Version = 1
	receipt, canonical = bind(wrongFormat, history)
	if scyllaMySQLReturnMatchesHistory(receipt, wrongFormat, canonical) {
		t.Fatal("native Issue return accepted a legacy stage format")
	}
}
