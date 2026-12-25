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

func verifyScyllaReportCutoverPreflight(t *testing.T, f mysqlScyllaHandoffFixture, coverage []byte) {
	t.Helper()
	ctx := t.Context()
	file := filepath.Join(t.TempDir(), "verified-frozen-insight.json")
	if err := os.WriteFile(file, coverage, 0o600); err != nil {
		t.Fatal(err)
	}
	coverageSHA := fmt.Sprintf("%x", sha256.Sum256(coverage))
	run := func(approvedSHA string) ([]byte, error) {
		return f.cli.run(ctx, migrationScyllaReportPreflight, f.intent.Stage, f.cli.source,
			"-"+scyllaVerifiedStageFlag+"="+f.intent.VerifiedStageSHA256, "-"+scyllaRuntimeRoleFlag+"="+f.intent.RuntimeRole,
			"-"+scyllaInsightCoverageFileFlag+"="+file, "-"+scyllaInsightCoverageSHAFlag+"="+approvedSHA)
	}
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
}
