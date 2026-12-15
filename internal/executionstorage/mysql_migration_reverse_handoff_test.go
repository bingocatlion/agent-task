// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"strings"
	"testing"
	"time"
)

func TestMySQLReverseHandoffDecisionReplay(t *testing.T) {
	intent := MySQLReverseHandoffIntent{
		Stage: MySQLReverseCandidateIntent{
			Candidate: MySQLReverseCandidate{
				ServerUUID: "98e72143-0f13-4e62-a745-9a980d025884", Database: "candidate",
				WriterAccount: "stage@%", ReaderAccount: "verify@%",
			},
			Forward: MySQLPostgresCutover{
				MySQLPostgresMigrationBatch: MySQLPostgresMigrationBatch{
					ProjectID: "history", BatchID: "exact", SourceSHA256: strings.Repeat("a", 64),
				},
				RuntimeRole: "retired_runtime",
			},
			ReverseSHA256: strings.Repeat("b", 64),
		},
		OperatorAccount: "handoff@%", RuntimeAccount: "runtime@%", VerifiedStageSHA256: strings.Repeat("c", 64),
	}
	receipt := MySQLReverseHandoffReceipt{
		Kind: "postgres-mysql-reverse-handoff", Version: mysqlReverseHandoffVersion, State: "authorized",
		ProjectID: intent.Stage.Forward.ProjectID, BatchID: intent.Stage.Forward.BatchID,
		CandidateIdentitySHA256: mysqlReverseCandidateIdentity(intent.Stage.Candidate),
		VerifiedStageSHA256:     intent.VerifiedStageSHA256, ForwardSourceSHA256: intent.Stage.Forward.SourceSHA256,
		ReverseSourceSHA256: intent.Stage.ReverseSHA256, OriginalMySQLIdentitySHA256: strings.Repeat("d", 64),
		PostgresRuntimeRole: intent.Stage.Forward.RuntimeRole, StageWriterAccount: intent.Stage.Candidate.WriterAccount,
		StageReaderAccount: intent.Stage.Candidate.ReaderAccount, OperatorAccount: intent.OperatorAccount, RuntimeAccount: intent.RuntimeAccount,
		RuntimeWriterAuthorized: true, DecidedAt: time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC),
	}
	if err := checkMySQLReverseHandoffReplay(intent, receipt, "authorized"); err != nil {
		t.Fatal(err)
	}
	if err := checkMySQLReverseHandoffReplay(intent, receipt, "aborted"); err == nil || !strings.Contains(err.Error(), "authorized to write") {
		t.Fatalf("terminal authorization accepted abort: %v", err)
	}
	conflict := intent
	conflict.Stage.Forward.SourceSHA256 = strings.Repeat("e", 64)
	if err := checkMySQLReverseHandoffReplay(conflict, receipt, "authorized"); err == nil {
		t.Fatal("changed forward digest reused an authorization")
	}
	conflict = intent
	conflict.Stage.Candidate.ReaderAccount = "new_reader@%"
	if err := checkMySQLReverseHandoffReplay(conflict, receipt, "authorized"); err == nil {
		t.Fatal("changed verifier identity reused an authorization")
	}
	receipt.State, receipt.RuntimeWriterAuthorized = "aborted", false
	if err := checkMySQLReverseHandoffReplay(intent, receipt, "aborted"); err != nil {
		t.Fatal(err)
	}
	if err := checkMySQLReverseHandoffReplay(intent, receipt, "authorized"); err == nil {
		t.Fatal("aborted candidate was reauthorized")
	}
}

func TestMySQLReverseRuntimeGrant(t *testing.T) {
	for _, tc := range []struct {
		statement string
		allowed   bool
	}{
		{"GRANT SELECT ON `candidate`.* TO `runtime`@`%`", true},
		{"GRANT SELECT ON *.* TO `runtime`@`%`", false},
		{"GRANT SELECT ON `mysql`.`user` TO `runtime`@`%`", false},
		{"GRANT SELECT, INSERT, UPDATE, DELETE ON `candidate`.`issues` TO `runtime`@`%`", true},
		{"GRANT INSERT ON `candidate`.* TO `runtime`@`%`", false},
		{"GRANT UPDATE ON `candidate`.`EXECUTION_REVERSE_HANDOFF` TO `runtime`@`%`", false},
		{"GRANT DELETE ON `candidate`.`execution_reverse_migration_batches` TO `runtime`@`%`", false},
		{"GRANT INSERT ON `candidate`.`mantis_execution_schema_history` TO `runtime`@`%`", false},
		{"GRANT UPDATE ON `original`.`issues` TO `runtime`@`%`", false},
		{"GRANT CREATE, ALTER ON `candidate`.`issues` TO `runtime`@`%`", false},
		{"GRANT UPDATE ON `candidate`.`issues` TO `runtime`@`%` WITH GRANT OPTION", false},
	} {
		if mysqlReverseRuntimeGrant(tc.statement, "candidate") != tc.allowed {
			t.Errorf("unexpected runtime grant decision for %q", tc.statement)
		}
	}
}

func TestMySQLReverseHandoffOperatorGrant(t *testing.T) {
	for _, tc := range []struct {
		statement string
		allowed   bool
	}{
		{"GRANT SELECT ON `candidate`.* TO `handoff`@`%`", true},
		{"GRANT SELECT ON *.* TO `handoff`@`%`", false},
		{"GRANT SELECT ON `original`.* TO `handoff`@`%`", false},
		{"GRANT SELECT ON `mysql`.`user` TO `handoff`@`%`", false},
		{"GRANT SELECT (`User`, `Host`, `account_locked`) ON `mysql`.`user` TO `handoff`@`%`", true},
		{"GRANT SELECT (`User`, `authentication_string`) ON `mysql`.`user` TO `handoff`@`%`", false},
		{"GRANT SELECT ON `performance_schema`.`threads` TO `handoff`@`%`", true},
		{"GRANT SELECT ON `performance_schema`.* TO `handoff`@`%`", false},
		{"GRANT INSERT ON `candidate`.`execution_reverse_handoff` TO `handoff`@`%`", true},
		{"GRANT INSERT ON `candidate`.`projects` TO `handoff`@`%`", false},
		{"GRANT UPDATE ON `candidate`.`execution_reverse_handoff` TO `handoff`@`%`", false},
	} {
		if mysqlReverseHandoffOperatorGrant(tc.statement, "candidate") != tc.allowed {
			t.Errorf("unexpected operator grant decision for %q", tc.statement)
		}
	}
}
