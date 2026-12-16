// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"strings"
	"testing"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
)

func TestMySQLScyllaRuntimeRestorePublicationBindsExactBatchAndIndependentReadback(t *testing.T) {
	const project, runID = "fixture-project", "original-mysql-run"
	digest := strings.Repeat("a", 64)
	plan := MySQLScyllaRuntimeRestorePlan{Kind: scyllaRuntimeRestorePlanKind, Version: scyllaRuntimeRestorePlanVersion,
		Binding: executionstorage.ScyllaMySQLReturnBinding{CandidateIdentitySHA256: digest,
			Source: executionstorage.ScyllaMySQLReverseSourceProof{ProjectID: project, ScyllaCandidateSHA256: digest}},
		BatchID: "sql065_fixture", CandidateRowsSHA256: digest, AuthoritySHA256: digest, AuditSHA256: digest,
		SourceBindingSHA256: digest, PlanSHA256: digest, NativeBaselineSHA256: digest, NativeRowsSHA256: digest,
		ArchivedHistorySHA256: digest, NativeRowCounts: map[string]int{runCommandTable: 1}, ArchivedHistoryRows: map[string]int{"runner_tasks": 1},
		Runs: []MySQLScyllaRuntimeRestoreRun{{RunID: runID}}}
	journal, err := newScyllaRuntimeRestoreJournal(plan, "fixture_restorer")
	if err != nil {
		t.Fatal(err)
	}
	id, err := RunIDForDispatch(project, "ordinary-key")
	if err != nil {
		t.Fatal(err)
	}
	command := runCommand{address: strings.TrimPrefix(id, runIDPrefix), projectID: project, key: "ordinary-key", fingerprint: digest, state: commandActive,
		run: domain.Run{ID: runID, Status: "succeeded"}, mySQLOrigin: &mySQLDispatchOrigin{BatchID: journal.batch, OriginalRunID: runID,
			SourceIdentitySHA256: digest, SourceSHA256: digest}}
	inventory := &scyllaRuntimeRestoreNativeInventory{dispatches: map[string]string{command.address: mySQLDispatchIdentityDigest(command)}}
	readback := MySQLScyllaRuntimeRestoreReadbackReceipt{Kind: "scylladb-mysql-runtime-restore-readback", Version: 1, Binding: plan.Binding,
		AuthoritySHA256: digest, AuditSHA256: digest, SourceBindingSHA256: digest, PlanSHA256: digest, NativeBaselineSHA256: digest,
		NativeRowsSHA256: digest, ArchivedHistorySHA256: digest, NativeRowCounts: plan.NativeRowCounts, ArchivedHistoryRows: plan.ArchivedHistoryRows,
		PreparationSHA256: journal.sha}
	verified, err := hashMySQLScyllaReport(readback)
	if err != nil {
		t.Fatal(err)
	}
	publication, err := inventory.newRuntimeRestorePublication(plan, journal, readback, verified)
	if err != nil {
		t.Fatal(err)
	}
	body, err := publication.wire()
	if err != nil {
		t.Fatal(err)
	}
	if err := verifySQL065HistoricalPublication(command, project, artifactDigest(body), body); err != nil {
		t.Fatal(err)
	}
	noncanonical := append([]byte{' '}, body...)
	if err := verifySQL065HistoricalPublication(command, project, artifactDigest(noncanonical), noncanonical); err == nil {
		t.Fatal("historical publication accepted a noncanonical marker")
	}
	altered := command
	altered.fingerprint = strings.Repeat("b", 64)
	if err := verifySQL065HistoricalPublication(altered, project, artifactDigest(body), body); err == nil {
		t.Fatal("historical publication accepted a different command fingerprint")
	}
	altered = command
	copyOrigin := *command.mySQLOrigin
	copyOrigin.BatchID[0] ^= 0xff
	altered.mySQLOrigin = &copyOrigin
	if err := verifySQL065HistoricalPublication(altered, project, artifactDigest(body), body); err == nil {
		t.Fatal("historical publication accepted a different immutable batch")
	}
	readback.RuntimeWriterAuthorized = true
	invalid, err := hashMySQLScyllaReport(readback)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := inventory.newRuntimeRestorePublication(plan, journal, readback, invalid); err == nil {
		t.Fatal("historical publication accepted a readback that granted runtime writer authority")
	}
}
