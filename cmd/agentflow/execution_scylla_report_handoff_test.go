// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/repo"
	"agentflow/internal/runstore/scylladb"
)

func seedScyllaReportReverseInsightAttribution(t *testing.T, db *sql.DB) {
	t.Helper()
	var raw []byte
	var execution domain.InsightExecution
	if err := db.QueryRowContext(t.Context(), "SELECT payload FROM insight_executions WHERE source_id=?", fixtureOriginalInsightSource).Scan(&raw); err != nil ||
		json.Unmarshal(raw, &execution) != nil {
		t.Fatalf("read original Insight test execution: %v", err)
	}
	execution.ExternalUserID = "scylla-report-insight-original-user"
	execution.URL = "https://insight.test/execution?token=fixture-redaction-check"
	raw, err := json.Marshal(execution)
	if err != nil {
		t.Fatal(err)
	}
	mysqlExecFixture(t, db, `UPDATE insight_sources SET payload=JSON_SET(payload,'$.userMappings',JSON_OBJECT(?,?)) WHERE id=?`,
		execution.ExternalUserID, myScyllaFixtureUser, fixtureOriginalInsightSource)
	mysqlExecFixture(t, db, `UPDATE insight_executions SET payload=?,content_hash=?,user_id=? WHERE source_id=?`,
		raw, fmt.Sprintf("%x", sha256.Sum256(raw)), myScyllaFixtureUser, fixtureOriginalInsightSource)
}

func verifyScyllaReportHandoffAuthorization(t *testing.T, f mysqlScyllaHandoffFixture, coverage []byte, approvalSHA string, assertApprovalClosed func()) {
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
		f.recommissionRunnerSession = "afr_" + rand.Text() + rand.Text()
		run := verifyScyllaReportRunnerSettlement(t, f, password, authorization, runnerBinary)
		f.assertReplay(t, migrationScyllaHandoffVerify, first.body)
		assertApprovalClosed()
		verifyScyllaReportReverseSeal(t, f, decision, authorization, password, run.ID, func() { changeBaseline(changed) },
			func() { changeBaseline(created) })
	} else {
		f.runWorker(t, password, authorization)
		f.assertReplay(t, migrationScyllaHandoffVerify, first.body)
		assertApprovalClosed()
	}
	f.assertSourceFrozen(t)
	t.Log("SCYLLA_REPORT_HANDOFF_AUTHORIZATION verified one terminal decision, rejected stale or wrong authority, and wrote the first same-project Runner task")
}

func verifyScyllaReportReverseSeal(t *testing.T, f mysqlScyllaHandoffFixture, decision scylladb.MySQLScyllaHandoffReceipt,
	authorization, password, runID string, changeSource, restoreSource func(),
) {
	t.Helper()
	ctx := t.Context()
	const format = executionstorage.ScyllaMySQLReverseReportFormat
	option := fmt.Sprintf("-%s=%d", scyllaReverseFormatFlag, format)
	reject := func(want string) {
		t.Helper()
		if _, body, err := f.reverseSource(ctx, migrationScyllaReverseSeal, authorization, "", option); err == nil ||
			len(body) != 0 || !strings.Contains(err.Error(), want) {
			t.Fatalf("report reverse seal did not refuse %q: %v", want, err)
		}
		f.assertDecisionRows(t, 2)
	}
	reject("requires the Worker login to be disabled")
	f.query(t, fmt.Sprintf("DROP ROLE %q", f.intent.RuntimeRole))
	f.waitForRetiredReverseRunner(t)
	changeSource()
	reject("differs from the approved original SQL baseline")
	restoreSource()

	seal, sealed, err := f.reverseSource(ctx, migrationScyllaReverseSeal, authorization, "", option)
	binding := decision.ReportCutover
	approved := binding.Approval.Preflight
	if err != nil || seal.Version != format || seal.CatalogVersion != 26 || seal.Handoff != f.intent ||
		seal.AuthorizationSHA256 != authorization || seal.ReportApprovalSHA256 != binding.ApprovalSHA256 ||
		seal.OriginalSQLSHA256 != approved.OriginalSQLSHA256 || seal.OriginalDeliverySHA256 != approved.OriginalDeliverySHA256 {
		t.Fatalf("report reverse seal did not bind the exact authorized baseline: %v", err)
	}
	f.assertDecisionRows(t, 3)
	fence := scyllaReverseReceiptDigest(sealed)
	if _, verified, err := f.reverseSource(ctx, migrationScyllaReverseVerify, authorization, fence); err != nil || !bytes.Equal(sealed, verified) {
		t.Fatalf("independent reader could not reproduce the report reverse seal: %v", err)
	}
	if _, replay, err := f.reverseSource(ctx, migrationScyllaReverseSeal, authorization, "", option); err != nil || !bytes.Equal(sealed, replay) {
		t.Fatalf("report reverse seal replay did not preserve its terminal receipt: %v", err)
	}
	plan, first, err := f.reverseRowsPlan(ctx, authorization, fence)
	if err != nil || plan.Version != format || plan.Format != executionstorage.ScyllaMySQLReverseReportDigestFormat ||
		plan.NativeSnapshotSHA256 != seal.NativeSnapshotSHA256 || plan.OriginalSQLSHA256 != seal.OriginalSQLSHA256 ||
		plan.OriginalDeliverySHA256 != seal.OriginalDeliverySHA256 || plan.ReportApprovalSHA256 != binding.ApprovalSHA256 ||
		len(plan.NewRunIDs) != 1 || plan.NewRunIDs[0] != runID || len(plan.OriginalRunIDs) != 2 || plan.MySQLRows["runs"] != 3 ||
		plan.MySQLRows["repositories"] != 1 || plan.MySQLRows["mr_delivery_states"] != 1 || plan.OriginalInsightSources != 2 ||
		plan.OriginalInsightExecutions != 1 || !plan.RequiresReconciliation {
		t.Fatalf("report reverse plan lost the settled Run or original report data: %+v %v", plan, err)
	}
	if _, replay, err := f.reverseRowsPlan(ctx, authorization, fence); err != nil || !bytes.Equal(first, replay) {
		t.Fatalf("report reverse plan changed on independent readback: %v", err)
	}
	f.rejectWorker(t, f.intent.RuntimeRole, password, authorization, "", "", "closed by its reverse source fence")
	f.assertSourceFrozen(t)
	t.Log("SCYLLA_REPORT_REVERSE_SEAL verified original report history, settled Runner results, deterministic reverse plan and the closed writer")
	insightFormat := fmt.Sprintf("-%s=%d", scyllaReverseFormatFlag, executionstorage.ScyllaMySQLReverseInsightFormat)
	withInsight, raw, err := f.reverseRowsPlan(ctx, authorization, fence, insightFormat)
	if err != nil || withInsight.Format != executionstorage.ScyllaMySQLReverseInsightDigestFormat || withInsight.Version != executionstorage.ScyllaMySQLReverseInsightFormat ||
		withInsight.FenceSHA256 != fence || withInsight.NativeEvidenceSHA256 != plan.NativeEvidenceSHA256 || withInsight.SourceSHA256 == plan.SourceSHA256 ||
		withInsight.MySQLRows["insight_sources"] != 2 || withInsight.MySQLRows["insight_executions"] != 1 ||
		bytes.Contains(raw, []byte(fixtureOriginalInsightSource)) || bytes.Contains(raw, []byte("fixture-redaction-check")) {
		t.Fatalf("report reverse Insight plan did not extend the exact seal with the whole approved source and execution census: %v", err)
	}
	if _, replay, err := f.reverseRowsPlan(ctx, authorization, fence, insightFormat); err != nil || !bytes.Equal(raw, replay) {
		t.Fatalf("Insight SQL return plan changed on independent readback: %v", err)
	}
	verifyScyllaReportReverseCandidate(t, f, withInsight, insightFormat, runID)
}

func verifyScyllaReportReverseCandidate(t *testing.T, f mysqlScyllaHandoffFixture, plan scylladb.ScyllaMySQLReversePlan, option, runID string) {
	t.Helper()
	ctx := t.Context()
	var originalUUID string
	if err := f.sourceReader.QueryRowContext(ctx, "SELECT @@GLOBAL.server_uuid").Scan(&originalUUID); err != nil {
		t.Fatal(err)
	}
	dsn := os.Getenv(scyllaReverseCandidateFixtureDSN)
	candidate := prepareScyllaReverseCandidateBootstrap(t, dsn, originalUUID)
	release := f.installScyllaReverseNativeIssueCatalog(t, candidate, dsn, option)
	allowScyllaReverseCandidateStaging(t, candidate, true)
	database := quoteReverseCandidateFixtureName(candidate.binding.Database)
	const writer = "'reverse_e2e_writer'@'%'"
	const reader = "'reverse_e2e_reader'@'%'"
	for _, table := range []string{"repositories", "mr_delivery_states", "insight_sources", "insight_executions"} {
		candidate.exec(t, "GRANT INSERT ON "+database+"."+table+" TO "+writer)
	}
	command := func(action string, sourceFree bool, options ...string) ([]byte, error) {
		t.Helper()
		awaitReverseCandidateFixtureClients(t, candidate.admin)
		return f.scyllaReverseCandidateCommand(ctx, candidate, plan, action, sourceFree, options...)
	}
	if raw, err := command(migrationScyllaReverseCandidateStage, false, option); err == nil || len(raw) != 0 ||
		!strings.Contains(err.Error(), "does not match the original report handoff") {
		t.Fatalf("report reverse stage accepted a request without explicit report history: %v", err)
	}
	stageOptions := []string{option, "-" + scyllaReportHistoryFlag}
	staged, err := command(migrationScyllaReverseCandidateStage, false, stageOptions...)
	var receipt executionstorage.ScyllaMySQLReverseCandidateReceipt
	if err != nil || json.Unmarshal(staged, &receipt) != nil || receipt.Version != plan.Version || receipt.Source.Format != plan.Version ||
		receipt.Source.SourceSHA256 != plan.SourceSHA256 || receipt.Source.NativeEvidenceSHA256 != plan.NativeEvidenceSHA256 ||
		receipt.NativeIssueSQLReleaseSHA256 != release || receipt.NativeSnapshotSHA256 != plan.NativeSnapshotSHA256 ||
		receipt.OriginalSQLSHA256 != plan.OriginalSQLSHA256 || receipt.ReportApprovalSHA256 != plan.ReportApprovalSHA256 ||
		!maps.Equal(receipt.MySQLRows, plan.MySQLRows) || !receipt.RequiresReconciliation {
		t.Fatalf("report reverse candidate did not bind the project, settled Run and original delivery: %v", err)
	}
	if replay, err := command(migrationScyllaReverseCandidateStage, true, stageOptions...); err != nil || !bytes.Equal(replay, staged) {
		t.Fatalf("report reverse stage did not replay without the two original sources: %v", err)
	}
	candidate.exec(t, "ALTER USER "+writer+" ACCOUNT LOCK")
	candidate.exec(t, "ALTER USER "+reader+" ACCOUNT UNLOCK")
	verify := func() {
		t.Helper()
		if raw, err := command(migrationScyllaReverseCandidateVerify, true, stageOptions...); err != nil || !bytes.Equal(raw, staged) {
			t.Fatalf("report reverse candidate did not reproduce the exact receipt with neither source configured: %v", err)
		}
	}
	verify()
	var status string
	if err := candidate.admin.QueryRowContext(ctx, "SELECT status FROM runs WHERE id=?", runID).Scan(&status); err != nil || status != "succeeded" {
		t.Fatalf("the candidate did not preserve the settled original Run ID and state: %q %v", status, err)
	}
	const repo = "scylla-report-history-repository"
	const stamps = "SELECT created_at,updated_at FROM repositories WHERE id=?"
	var original, originalUpdate, copied, copiedUpdate sql.NullTime
	if err := f.sourceReader.QueryRowContext(ctx, stamps, repo).Scan(&original, &originalUpdate); err != nil {
		t.Fatal(err)
	}
	if err := candidate.admin.QueryRowContext(ctx, stamps, repo).Scan(&copied, &copiedUpdate); err != nil ||
		copied.Valid != original.Valid || !copied.Time.Equal(original.Time) || copiedUpdate.Valid != originalUpdate.Valid || !copiedUpdate.Time.Equal(originalUpdate.Time) {
		t.Fatalf("report reverse candidate changed the original nullable repository timestamps: %v", err)
	}
	changed := time.Date(2026, 10, 3, 9, 0, 0, 0, time.UTC)
	if original.Valid {
		changed = original.Time.Add(time.Minute)
	}
	const setTimes = "UPDATE repositories SET created_at=?,updated_at=? WHERE id=?"
	mysqlExecFixture(t, candidate.admin, setTimes, changed, originalUpdate, repo)
	if raw, err := command(migrationScyllaReverseCandidateVerify, true, stageOptions...); err == nil || len(raw) != 0 || !strings.Contains(err.Error(), "differs from the exact typed history") {
		t.Fatalf("report reverse verifier did not reject changed SQL delivery evidence: %v", err)
	}
	mysqlExecFixture(t, candidate.admin, setTimes, original, originalUpdate, repo)
	verify()
	conn := openReverseCandidateFixture(t, candidate.readerDSN)
	err = executionstorage.CheckMySQLReverseRuntimeStartup(ctx, conn, nil)
	conn.Close()
	if err == nil || !strings.Contains(err.Error(), "fenced for offline staging") {
		t.Fatalf("report reverse stage opened the ordinary MySQL writer: %v", err)
	}
	verifyScyllaReportReturnedInsight(t, f, candidate)
	const tamper = "UPDATE insight_sources SET token_hash=? WHERE id=?"
	mysqlExecFixture(t, candidate.admin, tamper, strings.Repeat("a", 64), fixtureUnusedInsightSource)
	if raw, err := command(migrationScyllaReverseCandidateVerify, true, stageOptions...); err == nil || len(raw) != 0 || !strings.Contains(err.Error(), "differs from the exact typed history") {
		t.Fatalf("report reverse verifier accepted an inserted credential on a historical Insight source: %v", err)
	}
	mysqlExecFixture(t, candidate.admin, tamper, nil, fixtureUnusedInsightSource)
	verify()
	t.Log("SCYLLA_REPORT_REVERSE_CANDIDATE verified isolated MySQL stage, exact original delivery SQL, source-free readback and the closed writer")
	t.Log("SCYLLA_REPORT_REVERSE_INSIGHT verified original and unused Insight sources, original usage and actor, revoked ingest authority and URL removal")
	verifyScyllaReportRunnerReconciliation(t, f, candidate, plan, staged, writer, reader)
	intent, err := f.intent.ReverseCandidateIntentForFormat(candidate.binding, plan.Keyspace, plan.AuthorizationSHA256,
		plan.FenceSHA256, plan.SourceSHA256, plan.NativeEvidenceSHA256, plan.Version)
	if err != nil {
		t.Fatal(err)
	}
	f.testScyllaReverseReturn(t, candidate, intent, plan, staged, reader, "authorize", domain.Run{ID: runID})
	t.Log("SCYLLA_REPORT_REVERSE_RETURN verified exclusive MySQL destination, retired ScyllaDB authority and native MySQL Worker activation")
}

func verifyScyllaReportReturnedInsight(t *testing.T, f mysqlScyllaHandoffFixture, candidate reverseCandidateFixture) {
	t.Helper()
	ctx := t.Context()
	awaitReverseCandidateFixtureClients(t, candidate.admin)
	store, err := repo.OpenMySQLExecution(ctx, candidate.readerDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	project := f.intent.Stage.ProjectID
	sources, err := store.InsightSources(project)
	if err != nil || len(sources) != 2 || sources[0].ID != fixtureOriginalInsightSource || sources[1].ID != fixtureUnusedInsightSource ||
		sources[0].TokenPrefix != "" || sources[1].TokenPrefix != "" || sources[0].UserMappings["scylla-report-insight-original-user"] != myScyllaFixtureUser {
		t.Fatalf("ordinary Insight readers did not retain the historical sources and attribution: %v", err)
	}
	var keys int
	if err := candidate.admin.QueryRowContext(ctx, "SELECT COUNT(*) FROM insight_sources WHERE token_hash IS NOT NULL").Scan(&keys); err != nil || keys != 0 {
		t.Fatalf("candidate reissued a historical Insight ingestion credential: %v", err)
	}
	rows, err := store.InsightExecutions(ctx, domain.AnalyticsFilter{ProjectID: project, UserID: fmt.Sprint(myScyllaFixtureUser)})
	if err != nil || len(rows) != 1 || rows[0].SourceID != fixtureOriginalInsightSource || rows[0].UserID != myScyllaFixtureUser ||
		rows[0].Value.ExternalExecutionID != "handoff-execution" || rows[0].Value.URL != "" ||
		len(rows[0].Value.Usage) != 1 || rows[0].Value.Usage[0].InputTokens != 19 {
		t.Fatalf("ordinary Insight readers lost the original workflow observation or exposed its URL: %v", err)
	}
	var originalRecord, originalExecution, copiedRecord, copiedExecution string
	const readKeys = "SELECT id, execution_key FROM insight_executions WHERE source_id=?"
	if err := f.sourceReader.QueryRowContext(ctx, readKeys, fixtureOriginalInsightSource).Scan(&originalRecord, &originalExecution); err != nil {
		t.Fatal(err)
	}
	if err := candidate.admin.QueryRowContext(ctx, readKeys, fixtureOriginalInsightSource).Scan(&copiedRecord, &copiedExecution); err != nil ||
		copiedRecord != originalRecord || copiedExecution != originalExecution {
		t.Fatalf("SQL return did not preserve the original record and replay identities: %v", err)
	}
}

func verifyScyllaReportRunnerReconciliation(t *testing.T, f mysqlScyllaHandoffFixture, candidate reverseCandidateFixture,
	plan scylladb.ScyllaMySQLReversePlan, staged []byte, writer, reader string,
) {
	t.Helper()
	ctx := t.Context()
	stageSHA := scyllaReverseReceiptDigest(staged)
	flags := []string{fmt.Sprintf("-%s=%d", scyllaReverseFormatFlag, plan.Version), "-" + scyllaReportHistoryFlag,
		"-" + scyllaReconcileVerifiedCandidateFlag + "=" + stageSHA}
	command := func(action string, sourceFree bool) ([]byte, error) {
		t.Helper()
		awaitReverseCandidateFixtureClients(t, candidate.admin)
		return f.scyllaReverseCandidateCommand(ctx, candidate, plan, action, sourceFree, flags...)
	}
	before, err := command(migrationScyllaReconciliationPlan, true)
	var preflight scylladb.ScyllaMySQLReconciliationPlan
	if err != nil || json.Unmarshal(before, &preflight) != nil || preflight.Source.Format != plan.Version ||
		preflight.VerifiedStageSHA256 != stageSHA || len(preflight.TerminalRunIDs) != 1 || preflight.TerminalRunIDs[0] != plan.NewRunIDs[0] ||
		preflight.DormantRunners != 1 || preflight.RunnerSessionsToRetire != 1 || preflight.TerminalRunnerTasks != 2 || preflight.RunnerEvents == 0 ||
		preflight.NativeCleanupReceipts != 1 || preflight.ReleasedQueueTickets != 1 {
		t.Fatalf("report reconciliation preflight lost native Runner evidence: %v", err)
	}
	candidate.exec(t, "ALTER USER "+reader+" ACCOUNT LOCK")
	for _, action := range []string{migrationScyllaRunnerHistoryCatalog, migrationScyllaReconciliationInit} {
		if raw, err := command(action, true); err != nil || len(raw) == 0 {
			t.Fatalf("install the exact report reconciliation release with %s: %v", action, err)
		}
	}
	database := quoteReverseCandidateFixtureName(candidate.binding.Database)
	for _, table := range []string{"runners", "runner_tasks", "runner_task_events", "execution_scylladb_reverse_reconciliation"} {
		candidate.exec(t, "GRANT INSERT ON "+database+"."+table+" TO "+writer)
	}
	candidate.exec(t, "ALTER USER "+writer+" ACCOUNT UNLOCK")
	written, err := command(migrationScyllaReconciliationStage, false)
	var receipt executionstorage.ScyllaMySQLReconciliationReceipt
	if err != nil || json.Unmarshal(written, &receipt) != nil || receipt.Source != preflight.Source || receipt.VerifiedStageSHA256 != stageSHA ||
		receipt.Rows["runners"] != 1 || receipt.Rows["runner_tasks"] != 2 || receipt.Rows["runner_task_events"] != preflight.RunnerEvents ||
		receipt.RetiredRunnerSessions != 1 || receipt.NativeSnapshotSHA256 != plan.NativeSnapshotSHA256 {
		t.Fatalf("failed to materialize the actual settled Runner history from the sealed report batch: %v", err)
	}
	if repeated, err := command(migrationScyllaReconciliationStage, true); err != nil || !bytes.Equal(repeated, written) {
		t.Fatalf("report Runner reconciliation did not replay the committed receipt without source connections: %v", err)
	}
	candidate.exec(t, "ALTER USER "+writer+" ACCOUNT LOCK")
	candidate.exec(t, "ALTER USER "+reader+" ACCOUNT UNLOCK")
	if readback, err := command(migrationScyllaReconciliationVerify, true); err != nil || !bytes.Equal(readback, written) {
		t.Fatalf("independent MySQL reader did not verify the exact report Runner reconciliation: %v", err)
	}
	var active int
	if err := candidate.admin.QueryRowContext(ctx, `SELECT COUNT(*) FROM runners WHERE COALESCE(session_token_hash,'')<>'' OR session_expires_at IS NOT NULL`).Scan(&active); err != nil || active != 0 {
		t.Fatalf("the reconciled record preserved a live Runner credential: %d %v", active, err)
	}
	conn := openReverseCandidateFixture(t, candidate.readerDSN)
	err = executionstorage.CheckMySQLReverseRuntimeStartup(ctx, conn, nil)
	conn.Close()
	if err == nil || !strings.Contains(err.Error(), "fenced for offline staging") {
		t.Fatalf("report Runner reconciliation opened the ordinary MySQL writer: %v", err)
	}
	t.Log("SCYLLA_REPORT_REVERSE_RECONCILIATION verified recovered Runner identities, exact terminal task events, source-free readback and the closed writer")
}
