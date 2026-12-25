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

func verifyScyllaReportCutoverPreflight(t *testing.T, f mysqlScyllaHandoffFixture, coverage []byte) (string, func()) {
	t.Helper()
	ctx := t.Context()
	file := filepath.Join(t.TempDir(), "verified-frozen-insight.json")
	if err := os.WriteFile(file, coverage, 0o600); err != nil {
		t.Fatal(err)
	}
	coverageSHA := fmt.Sprintf("%x", sha256.Sum256(coverage))
	execute := func(action, approvedSHA string, extra ...string) ([]byte, error) {
		opts := []string{
			"-" + scyllaVerifiedStageFlag + "=" + f.intent.VerifiedStageSHA256, "-" + scyllaRuntimeRoleFlag + "=" + f.intent.RuntimeRole,
			"-" + scyllaInsightCoverageFileFlag + "=" + file, "-" + scyllaInsightCoverageSHAFlag + "=" + approvedSHA,
		}
		return f.cli.run(ctx, action, f.intent.Stage, f.cli.source, append(opts, extra...)...)
	}
	run := func(approvedSHA string) ([]byte, error) { return execute(migrationScyllaReportPreflight, approvedSHA) }
	f.assertDecisionRows(t, 0)
	if output, err := run(strings.Repeat("0", 64)); err == nil || len(output) != 0 || !strings.Contains(err.Error(), "differs from the approved SHA-256") {
		t.Fatalf("cutover preflight accepted an unapproved coverage file: %v", err)
	}
	read := func() (scylladb.MySQLScyllaReportCutoverPreflight, []byte) {
		t.Helper()
		body, err := run(coverageSHA)
		var result scylladb.MySQLScyllaReportCutoverPreflight
		if err != nil || json.Unmarshal(body, &result) != nil || result.Kind != "mysql-scylladb-report-cutover-preflight" ||
			result.Version != 1 || result.Intent != f.intent || result.InsightCoverageSHA256 != coverageSHA ||
			len(result.OriginalSQLSHA256) != 64 || len(result.OriginalDeliverySHA256) != 64 || result.TargetWriteAuthorized {
			t.Fatalf("cutover preflight did not verify the original reversible source and offline candidate: %+v %v", result, err)
		}
		return result, body
	}
	before, exact := read()
	if _, again := read(); !bytes.Equal(again, exact) {
		t.Fatal("identical original and candidate data returned a different preflight")
	}
	changeFrozenSource := func(query string, args ...any) {
		t.Helper()
		f.unfreezeSource(t)
		mysqlExecFixture(t, f.sourceAdmin, query, args...)
		mysqlExecFixture(t, f.sourceAdmin, "SET PERSIST super_read_only = ON")
	}
	const outside = 12345
	changeFrozenSource("INSERT INTO users (id,login_name) VALUES (?, 'report-cutover-outside-project')", outside)
	if output, err := run(coverageSHA); err == nil || len(output) != 0 || !strings.Contains(err.Error(), "relation users contains data outside") {
		t.Fatalf("the cutover source census accepted an account outside the migrated project: %v", err)
	}
	changeFrozenSource("DELETE FROM users WHERE id=?", outside)

	const repository = "scylla-report-history-repository"
	var createdAt, updatedAt sql.NullTime
	if err := f.sourceReader.QueryRowContext(ctx, "SELECT created_at,updated_at FROM repositories WHERE id=?", repository).
		Scan(&createdAt, &updatedAt); err != nil {
		t.Fatal(err)
	}
	changedCreatedAt := time.Date(2026, time.October, 3, 9, 0, 0, 0, time.UTC)
	if createdAt.Valid {
		changedCreatedAt = createdAt.Time.Add(time.Minute)
	}
	changeFrozenSource("UPDATE repositories SET created_at=?,updated_at=? WHERE id=?", changedCreatedAt, updatedAt, repository)
	changed, _ := read()
	if changed.OriginalSQLSHA256 == before.OriginalSQLSHA256 || changed.OriginalDeliverySHA256 == before.OriginalDeliverySHA256 {
		t.Fatal("the preflight did not bind a change to original repository SQL columns outside the report view")
	}
	changeFrozenSource("UPDATE repositories SET created_at=?,updated_at=? WHERE id=?", createdAt, updatedAt, repository)
	if _, restored := read(); !bytes.Equal(restored, exact) {
		t.Fatal("restoring the exact SQL delivery rows did not restore the original preflight")
	}
	f.assertDecisionRows(t, 0)
	f.assertSourceFrozen(t)
	f.rejectWorker(t, f.intent.RuntimeRole, "fixture-unprovisioned", strings.Repeat("a", 64), "", "", "lacks an authorized handoff")
	t.Log("SCYLLA_REPORT_CUTOVER_PREFLIGHT verified the complete source census and original reversible rows without authorizing a writer")

	preflightSHA := fmt.Sprintf("%x", sha256.Sum256(exact))
	approval := func(action, digest string) ([]byte, error) {
		return execute(action, coverageSHA, "-"+scyllaReportPreflightSHAFlag+"="+digest)
	}
	rejectApproval := func(action, digest, want string) {
		t.Helper()
		if body, err := approval(action, digest); len(body) != 0 || err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("report cutover approval did not refuse %q without returning a receipt: %v", want, err)
		}
	}
	rejectApproval(migrationScyllaReportVerify, preflightSHA, "approval has not been committed")
	rejectApproval(migrationScyllaReportApprove, strings.Repeat("0", 64), "preflight differs from the approved SHA-256")
	type result struct {
		body []byte
		err  error
	}
	outcomes := make(chan result, 2)
	for range 2 {
		go func() {
			body, err := approval(migrationScyllaReportApprove, preflightSHA)
			outcomes <- result{body, err}
		}()
	}
	first, second := <-outcomes, <-outcomes
	var accepted scylladb.MySQLScyllaReportCutoverApproval
	if first.err != nil || second.err != nil || !bytes.Equal(first.body, second.body) || json.Unmarshal(first.body, &accepted) != nil ||
		accepted.Kind != "mysql-scylladb-report-cutover-approval" || accepted.Version != 1 || accepted.ApprovedPreflightSHA256 != preflightSHA ||
		accepted.Preflight != before || accepted.ApprovedAt.IsZero() || accepted.TargetWriteAuthorized {
		t.Fatalf("concurrent report cutover approval did not return one exact receipt: %v, %v", first.err, second.err)
	}
	f.assertDecisionRows(t, 1) // The only journal row is the approval.
	verifyExactApproval := func() {
		t.Helper()
		if body, err := approval(migrationScyllaReportVerify, preflightSHA); err != nil || !bytes.Equal(body, first.body) {
			t.Fatalf("independent readback did not return the same cutover approval: %v", err)
		}
	}
	verifyExactApproval()
	changeFrozenSource("UPDATE repositories SET created_at=?,updated_at=? WHERE id=?", changedCreatedAt, updatedAt, repository)
	rejectApproval(migrationScyllaReportVerify, preflightSHA, "preflight differs from the approved SHA-256")
	_, changedPreflight := read()
	rejectApproval(migrationScyllaReportApprove, fmt.Sprintf("%x", sha256.Sum256(changedPreflight)), "different or invalid approval")
	changeFrozenSource("UPDATE repositories SET created_at=?,updated_at=? WHERE id=?", createdAt, updatedAt, repository)
	verifyExactApproval()
	f.assertDecisionRows(t, 1)
	f.assertSourceFrozen(t)
	approvalSHA := fmt.Sprintf("%x", sha256.Sum256(first.body))
	f.rejectWorker(t, f.intent.RuntimeRole, "fixture-unprovisioned", approvalSHA, "", "", "lacks an authorized handoff")
	t.Log("SCYLLA_REPORT_CUTOVER_APPROVAL persisted a single exact concurrent approval, rejected source drift, and left the writer closed")
	return approvalSHA, func() {
		t.Helper()
		rejectApproval(migrationScyllaReportVerify, preflightSHA, "requires an undecided offline candidate")
	}
}
