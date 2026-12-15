// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"

	"agentflow/internal/executionstorage"
	"agentflow/internal/runstore/scylladb"
)

func TestMySQLScyllaReverseIssueDispatchBaseline(t *testing.T) {
	if os.Getenv(scyllaMigrationFixturePrefix+"REVERSE_ISSUE_DISPATCH") != "1" {
		t.Skip("requires fresh isolated MySQL source, authenticated TLS ScyllaDB and a separate MySQL candidate")
	}
	dsn := os.Getenv(scyllaReverseCandidateFixtureDSN)
	if dsn == "" {
		t.Fatal("requires the isolated MySQL reverse candidate DSN")
	}
	ctx := t.Context()
	f := prepareMySQLScyllaHandoff(t, func(f mysqlScyllaHandoffFixture) {
		seedMySQLScyllaIssueDispatch(t, f)
	})
	f.query(t, fmt.Sprintf("REVOKE MODIFY ON TABLE %s FROM %q", f.table("mysql_issue_dispatch_imports"), f.candidate.Stager))
	f.sealStaging(t)
	_, authRaw, err := f.decision(ctx, string(scylladb.AuthorizeMySQLScyllaHandoff), f.cli.source, f.intent)
	if err != nil {
		t.Fatal(err)
	}
	auth := scyllaReverseReceiptDigest(authRaw)
	f.provisionWorker(t)
	const format = executionstorage.ScyllaMySQLReverseIssueDispatchFormat
	option := fmt.Sprintf("-%s=%d", scyllaReverseFormatFlag, format)
	if _, _, err := f.reverseSource(ctx, migrationScyllaReverseSeal, auth, "", option); err == nil ||
		!strings.Contains(err.Error(), "Worker login to be disabled") {
		t.Fatalf("v2 source seal accepted an enabled Worker: %v", err)
	}
	f.query(t, fmt.Sprintf("DROP ROLE %q", f.intent.RuntimeRole))
	f.rejectReverseSource(t, migrationScyllaReverseSeal, auth, "", "explicit v26 seal")

	// A missing native Issue index makes the typed projection incomplete.
	// Refuse before the irreversible reverse record is written.
	const issueScope = "project:" + myScyllaFixtureProject
	index := f.table("issue_index")
	var bucket int
	if err := f.admin.QueryWithContext(ctx, "SELECT bucket FROM "+index+" WHERE scope=? AND issue_id=? ALLOW FILTERING",
		issueScope, scyllaDispatchRecoveryIssue).Scan(&bucket); err != nil {
		t.Fatal(err)
	}
	f.query(t, "DELETE FROM "+index+" WHERE scope=? AND bucket=? AND issue_id=?", issueScope, bucket, scyllaDispatchRecoveryIssue)
	if _, raw, err := f.reverseSource(ctx, migrationScyllaReverseSeal, auth, "", option); err == nil || len(raw) != 0 {
		t.Fatal("the v2 seal accepted an incomplete native Issue index")
	}
	f.assertDecisionRows(t, 1)
	f.query(t, "INSERT INTO "+index+" (scope,bucket,issue_id) VALUES (?,?,?)", issueScope, bucket, scyllaDispatchRecoveryIssue)

	sealed, raw, err := f.reverseSource(ctx, migrationScyllaReverseSeal, auth, "", option)
	if err != nil || sealed.Version != 2 || sealed.CatalogVersion != 26 || sealed.Handoff != f.intent {
		t.Fatalf("could not seal the exact v26 Issue dispatch source: %+v %v", sealed, err)
	}
	f.assertDecisionRows(t, 2)
	fence := scyllaReverseReceiptDigest(raw)
	if _, verified, err := f.reverseSource(ctx, migrationScyllaReverseVerify, auth, fence); err != nil || !bytes.Equal(raw, verified) {
		t.Fatalf("independent v26 source proof did not reproduce the fence: %v", err)
	}
	plan, planRaw, err := f.reverseRowsPlan(ctx, auth, fence)
	if err != nil || plan.Version != format || plan.Format != executionstorage.ScyllaMySQLReverseIssueDispatchDigestFormat ||
		plan.MySQLRows["issue_dispatch_attempts"] != 4 || plan.MySQLRows["tasks"] != 2 || plan.MySQLRows["runs"] != 2 ||
		plan.MySQLRows["run_dispatch_keys"] != 3 || plan.RequiredNativeRows["mantis_execution_mysql_issue_dispatch_imports"] != 6 {
		t.Fatalf("v26 reverse plan lost original attempts, Tasks or private Run scope: %+v %v", plan, err)
	}
	if _, got, err := f.reverseRowsPlan(ctx, auth, fence); err != nil || !bytes.Equal(planRaw, got) {
		t.Fatalf("independent v26 source plan changed: %v", err)
	}
	f.testScyllaIssueDispatchReverseCandidate(t, dsn, plan, option)
	f.assertSourceFrozen(t)
}

func (f mysqlScyllaHandoffFixture) testScyllaIssueDispatchReverseCandidate(t *testing.T, dsn string, plan scylladb.ScyllaMySQLReversePlan, option string) {
	t.Helper()
	ctx := t.Context()
	var originalUUID string
	if err := f.sourceReader.QueryRowContext(ctx, "SELECT @@GLOBAL.server_uuid").Scan(&originalUUID); err != nil {
		t.Fatal(err)
	}
	candidate := prepareScyllaReverseCandidateFixture(t, dsn, originalUUID, executionstorage.ScyllaMySQLReverseIssueDispatchFormat)
	cmd := func(action string, sourceFree bool, args ...string) ([]byte, error) {
		return f.scyllaReverseCandidateCommand(ctx, candidate, plan, action, sourceFree, args...)
	}
	assertEmpty := func() {
		t.Helper()
		tables := append(slices.Clone(reverseCandidateFixtureRelations), "issue_dispatch_attempts", scyllaReverseFixtureJournal, scyllaReverseFixtureArchive)
		for _, table := range tables {
			var count int
			if err := candidate.admin.QueryRowContext(ctx, "SELECT count(*) FROM "+quoteReverseCandidateFixtureName(table)).Scan(&count); err != nil || count != 0 {
				t.Fatalf("failed v2 import left rows in %s: %d %v", table, count, err)
			}
		}
	}
	awaitReverseCandidateFixtureClients(t, candidate.admin)
	if raw, err := cmd(migrationScyllaReverseCandidateStage, false); err == nil || len(raw) != 0 {
		t.Fatal("legacy import accepted the v26 Issue dispatch plan")
	}
	assertEmpty()
	candidate.exec(t, "ALTER TABLE "+scyllaReverseFixtureJournal+" ADD CONSTRAINT scylla_v2_fixture_reject_receipt CHECK (JSON_LENGTH(receipt)=0)")
	awaitReverseCandidateFixtureClients(t, candidate.admin)
	if raw, err := cmd(migrationScyllaReverseCandidateStage, false, option); err == nil || len(raw) != 0 || !strings.Contains(err.Error(), "3819") {
		t.Fatalf("v2 candidate did not reach the journal rejection after staging: %v", err)
	}
	assertEmpty()
	candidate.exec(t, "ALTER TABLE "+scyllaReverseFixtureJournal+" DROP CHECK scylla_v2_fixture_reject_receipt")
	awaitReverseCandidateFixtureClients(t, candidate.admin)
	staged, err := cmd(migrationScyllaReverseCandidateStage, false, option)
	var receipt executionstorage.ScyllaMySQLReverseCandidateReceipt
	if err != nil || json.Unmarshal(staged, &receipt) != nil || receipt.Version != 2 || receipt.Source.Format != 2 ||
		receipt.NativeSnapshotSHA256 != plan.NativeSnapshotSHA256 || receipt.MySQLRows["issue_dispatch_attempts"] != 4 ||
		receipt.MySQLRows["tasks"] != 2 || receipt.MySQLRows["runs"] != 2 {
		t.Fatalf("candidate did not retain the complete v2 history: %+v %v", receipt, err)
	}
	awaitReverseCandidateFixtureClients(t, candidate.admin)
	if replay, err := cmd(migrationScyllaReverseCandidateStage, true, option); err != nil || !bytes.Equal(replay, staged) {
		t.Fatalf("exact v2 stage replay required the original sources: %v", err)
	}
	candidate.exec(t, "ALTER USER 'reverse_e2e_writer'@'%' ACCOUNT LOCK")
	candidate.exec(t, "ALTER USER 'reverse_e2e_reader'@'%' ACCOUNT UNLOCK")
	source := readReverseFixtureIssueDispatchHistory(t, f.sourceReader, "")
	target := readReverseFixtureIssueDispatchHistory(t, candidate.admin, "")
	if len(source.attempts) != 4 || len(source.tasks) != 2 || !slices.Equal(source.attempts, target.attempts) || !slices.Equal(source.tasks, target.tasks) {
		t.Fatal("independent SQL readback changed an original Issue attempt or Task")
	}
	var privateKeys int
	if err := candidate.admin.QueryRowContext(ctx, "SELECT COUNT(*) FROM run_dispatch_keys WHERE run_id=?", scyllaDispatchOriginalRun).Scan(&privateKeys); err != nil || privateKeys != 0 {
		t.Fatalf("candidate invented a dispatch key for a historical unkeyed Run: %d %v", privateKeys, err)
	}
	mysqlExecFixture(t, candidate.admin, "UPDATE issue_dispatch_attempts SET finished_at=? WHERE task_id=?", "2026-10-03T09:18:07.654912346Z", scyllaDispatchRecoveryTask)
	awaitReverseCandidateFixtureClients(t, candidate.admin)
	if raw, err := cmd(migrationScyllaReverseCandidateVerify, true, option); err == nil || len(raw) != 0 {
		t.Fatal("independent v2 verifier accepted a one-nanosecond change to the SQL ledger")
	}
	mysqlExecFixture(t, candidate.admin, "UPDATE issue_dispatch_attempts SET finished_at=? WHERE task_id=?", scyllaDispatchFinished, scyllaDispatchRecoveryTask)
	awaitReverseCandidateFixtureClients(t, candidate.admin)
	if verified, err := cmd(migrationScyllaReverseCandidateVerify, true, option); err != nil || !bytes.Equal(verified, staged) {
		t.Fatalf("independent v2 readback did not reproduce the stage receipt: %v", err)
	}
}
