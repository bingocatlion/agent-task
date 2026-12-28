// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"agentflow/internal/executionstorage"
)

func testScyllaFamilyProtectedMySQLMaterialization(t *testing.T, f reverseCandidateFixture,
	intent executionstorage.ScyllaMySQLFamilyReturnStageIntent, stage, stageSHA string, relations []string,
	evidence executionstorage.ScyllaMySQLFamilyReturnSourceEvidence,
) {
	t.Helper()
	const reader, writer = "'reverse_e2e_reader'@'%'", "'reverse_e2e_writer'@'%'"
	database := quoteReverseCandidateFixtureName(f.binding.Database)
	journal := database + "." + executionstorage.ScyllaMySQLFamilyReturnRowsTable
	evidence.Rows = scyllaFamilyMySQLFixtureRows(t)
	evidence.DeletedRunIDs = []string{"discarded-family-run"}
	prior := evidence.Rows[0]
	cols := make([]string, 0, len(prior.Columns))
	for _, name := range prior.Columns {
		cols = append(cols, quoteReverseCandidateFixtureName(name))
	}
	mysqlExecFixture(t, f.admin, "INSERT INTO runs ("+strings.Join(cols, ",")+") VALUES ("+strings.Repeat("?,", len(cols)-1)+"?)", prior.Values...)
	evidence.ReadRetainedHistory = func(context.Context) (executionstorage.ScyllaMySQLRetainedExecutionHistory, error) {
		return executionstorage.ScyllaMySQLRetainedExecutionHistory{Audit: executionstorage.ScyllaMySQLPostWriteAudit{
			AuditSHA256: strings.Repeat("d", 64), Binding: executionstorage.ScyllaMySQLReturnBinding{CandidateServerUUID: evidence.ReturnedServerUUID},
		}, Rows: []executionstorage.MySQLReverseStageRow{prior}}, nil
	}
	operation := func(dsn string, action executionstorage.ScyllaMySQLFamilyMaterializationAction, pin string, refused error) (executionstorage.ScyllaMySQLFamilyMaterializationReceipt, error) {
		t.Helper()
		awaitReverseCandidateFixtureClients(t, f.admin)
		conn := openReverseCandidateFixture(t, dsn)
		defer conn.Close()
		return executionstorage.ProcessScyllaMySQLFamilyMaterialization(t.Context(), conn, intent, stageSHA, pin, action,
			func(_ context.Context, use func(executionstorage.ScyllaMySQLFamilyReturnSourceEvidence, func(context.Context) error) error) error {
				return use(evidence, func(context.Context) error { return refused })
			})
	}
	assertCounts := func(runs, decisions int) {
		t.Helper()
		var recordedRuns, recordedDecisions int
		query := "SELECT (SELECT COUNT(*) FROM runs),(SELECT COUNT(*) FROM " + journal + ")"
		if err := f.admin.QueryRowContext(t.Context(), query).Scan(&recordedRuns, &recordedDecisions); err != nil || recordedRuns != runs || recordedDecisions != decisions {
			t.Fatalf("unexpected protected SQL 067 state: runs=%d, decisions=%d, error=%v", recordedRuns, recordedDecisions, err)
		}
	}
	f.exec(t, "ALTER USER "+reader+" ACCOUNT LOCK")
	f.exec(t, "ALTER USER "+writer+" ACCOUNT UNLOCK")
	if _, err := operation(f.writerDSN, executionstorage.ScyllaMySQLFamilyApply, "", nil); err == nil || !strings.Contains(err.Error(), "run scope already contains data") {
		t.Fatalf("legacy SQL 067 unexpectedly wrote the shared key: %v", err)
	}
	intent.PreservePredecessor = true
	f.exec(t, "UPDATE runs SET revision=2 WHERE id='family-root-stage'")
	if _, err := operation(f.writerDSN, executionstorage.ScyllaMySQLFamilyApply, "", nil); err == nil || !strings.Contains(err.Error(), "retained predecessor") {
		t.Fatalf("protected SQL 067 accepted a changed original row: %v", err)
	}
	f.exec(t, "UPDATE runs SET revision=1 WHERE id='family-root-stage'")
	refused := errors.New("fixture refuses the last source check")
	if _, err := operation(f.writerDSN, executionstorage.ScyllaMySQLFamilyApply, "", refused); !errors.Is(err, refused) {
		t.Fatalf("protected SQL 067 accepted a failed source recheck: %v", err)
	}
	assertCounts(1, 0)
	applied, err := operation(f.writerDSN, executionstorage.ScyllaMySQLFamilyApply, "", nil)
	if err != nil || len(applied.PredecessorSHA256) != 64 || applied.Rows != len(evidence.Rows) {
		t.Fatalf("protected SQL 067 did not bind the predecessor and materialize the new rows: %v", err)
	}
	assertCounts(2, 1)
	body, err := json.Marshal(applied)
	if err != nil {
		t.Fatal(err)
	}
	pin := scyllaReverseReceiptDigest(append(body, '\n'))
	if replay, err := operation(f.writerDSN, executionstorage.ScyllaMySQLFamilyApply, "", nil); err != nil || replay != applied {
		t.Fatalf("protected SQL 067 changed on replay: %v", err)
	}
	for _, relation := range relations {
		table := database + "." + relation
		f.exec(t, "REVOKE INSERT ON "+table+" FROM "+writer)
		f.exec(t, "GRANT DELETE ON "+table+" TO "+writer)
	}
	intent.PreservePredecessor = false
	if _, err := operation(f.writerDSN, executionstorage.ScyllaMySQLFamilyRollback, pin, nil); err == nil {
		t.Fatal("legacy rollback accepted a protected materialization")
	}
	assertCounts(2, 1)
	intent.PreservePredecessor = true
	rolledBack, err := operation(f.writerDSN, executionstorage.ScyllaMySQLFamilyRollback, pin, nil)
	if err != nil || rolledBack.RolledBackAt.IsZero() || rolledBack.PredecessorSHA256 != applied.PredecessorSHA256 {
		t.Fatalf("could not roll back only the protected materialization's new rows: %v", err)
	}
	assertCounts(1, 2)
	var id string
	if err := f.admin.QueryRowContext(t.Context(), "SELECT id FROM runs").Scan(&id); err != nil || id != "family-root-stage" {
		t.Fatalf("protected rollback lost the original Run: %v", err)
	}
	for _, relation := range relations {
		f.exec(t, "REVOKE DELETE ON "+database+"."+relation+" FROM "+writer)
	}
	f.exec(t, "REVOKE INSERT ON "+journal+" FROM "+writer)
	f.exec(t, "GRANT INSERT ON "+stage+" TO "+writer)
	f.exec(t, "ALTER USER "+writer+" ACCOUNT LOCK")
	f.exec(t, "ALTER USER "+reader+" ACCOUNT UNLOCK")
	if observed, err := operation(f.readerDSN, executionstorage.ScyllaMySQLFamilyVerify, pin, nil); err != nil || observed != rolledBack {
		t.Fatalf("independent reader did not reproduce the protected rollback: %v", err)
	}
	t.Log("SCYLLA_FAMILY_MYSQL_ROWS verified atomic typed apply, protected exact overlap, drift refusal and original Run after rollback")
}
