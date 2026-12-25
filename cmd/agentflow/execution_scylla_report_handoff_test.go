// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"bytes"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"agentflow/internal/runstore/scylladb"
)

func verifyScyllaReportHandoffAuthorization(t *testing.T, f mysqlScyllaHandoffFixture, coverage []byte, approvalSHA string) {
	t.Helper()
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "approved-coverage.json")
	if err := os.WriteFile(path, coverage, 0o600); err != nil {
		t.Fatal(err)
	}
	coverageSHA := fmt.Sprintf("%x", sha256.Sum256(coverage))
	authorize := func(approved string) ([]byte, error) {
		return f.cli.run(ctx, migrationScyllaReportAuthorize, f.intent.Stage, f.cli.source,
			"-"+scyllaVerifiedStageFlag+"="+f.intent.VerifiedStageSHA256, "-"+scyllaRuntimeRoleFlag+"="+f.intent.RuntimeRole,
			"-"+scyllaInsightCoverageFileFlag+"="+path, "-"+scyllaInsightCoverageSHAFlag+"="+coverageSHA,
			"-"+scyllaReportApprovalSHAFlag+"="+approved)
	}
	if body, err := authorize(strings.Repeat("a", 64)); len(body) != 0 || err == nil ||
		!strings.Contains(err.Error(), "approval differs from the authorized SHA-256") {
		t.Fatalf("report handoff accepted an unapproved baseline: %v", err)
	}
	f.assertDecisionRows(t, 1)
	type outcome struct {
		body []byte
		err  error
	}
	results := make(chan outcome, 2)
	for range 2 {
		go func() {
			body, err := authorize(approvalSHA)
			results <- outcome{body, err}
		}()
	}
	first, second := <-results, <-results
	var decision scylladb.MySQLScyllaHandoffReceipt
	if first.err != nil || second.err != nil || !bytes.Equal(first.body, second.body) ||
		json.Unmarshal(first.body, &decision) != nil || decision.Version != 2 || decision.State != "authorized" ||
		decision.Intent != f.intent || !decision.RuntimeWriterAuthorized || decision.ReportCutover == nil ||
		decision.ReportCutover.ApprovalSHA256 != approvalSHA {
		t.Fatalf("concurrent authorizations did not produce a single approved report handoff: %v, %v", first.err, second.err)
	}
	f.assertDecisionRows(t, 2)
	f.assertReplay(t, migrationScyllaHandoffVerify, first.body)
	f.rejectDecision(t, string(scylladb.AbortMySQLScyllaHandoff), "", f.intent, "was authorized to write")
	authorization := fmt.Sprintf("%x", sha256.Sum256(first.body))
	if _, err := scylladb.SealMySQLScyllaNativeIssueReverseSource(ctx, f.candidate, f.cli.config["VERIFY_PASSWORD"],
		f.sourceReader, f.intent, authorization); err == nil || !strings.Contains(err.Error(), "report-aware reverse source format") {
		t.Fatalf("ordinary reverse source accepted report history: %v", err)
	}
	password := f.provisionWorker(t)
	f.rejectWorker(t, f.intent.RuntimeRole, password, approvalSHA, "", "", "authorization differs")
	f.unfreezeSource(t)
	f.rejectWorker(t, f.intent.RuntimeRole, password, authorization, "", "", "requires MySQL super_read_only")
	mysqlExecFixture(t, f.sourceAdmin, "SET PERSIST super_read_only = ON")

	const repo = "scylla-report-history-repository"
	var created, updated sql.NullTime
	if err := f.sourceReader.QueryRowContext(ctx, "SELECT created_at,updated_at FROM repositories WHERE id=?", repo).
		Scan(&created, &updated); err != nil {
		t.Fatal(err)
	}
	changeBaseline := func(value any) {
		f.unfreezeSource(t)
		mysqlExecFixture(t, f.sourceAdmin, "UPDATE repositories SET created_at=?,updated_at=? WHERE id=?", value, updated, repo)
		mysqlExecFixture(t, f.sourceAdmin, "SET PERSIST super_read_only = ON")
	}
	changed := time.Date(2026, 10, 3, 9, 0, 0, 0, time.UTC)
	if created.Valid {
		changed = created.Time.Add(time.Minute)
	}
	changeBaseline(changed)
	f.rejectWorker(t, f.intent.RuntimeRole, password, authorization, "", "", "differs from the approved original SQL baseline")
	changeBaseline(created)
	if runnerBinary := os.Getenv(scyllaReportRunnerFixtureBinaryEnv); runnerBinary != "" {
		verifyScyllaReportRunnerSettlement(t, f, password, authorization, runnerBinary)
	} else {
		f.runWorker(t, password, authorization)
	}
	f.assertSourceFrozen(t)
	f.assertReplay(t, migrationScyllaHandoffVerify, first.body)
	t.Log("SCYLLA_REPORT_HANDOFF_AUTHORIZATION verified one terminal decision, rejected stale or wrong authority, and wrote the first same-project Runner task")
}
