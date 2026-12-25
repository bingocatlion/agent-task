// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/netip"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	"agentflow/internal/executionstorage"
	"agentflow/internal/runstore/scylladb"

	"github.com/gocql/gocql"
)

const scyllaHandoffScenarioEnv = scyllaMigrationFixturePrefix + "HANDOFF_SCENARIO"
const scyllaHandoffFixtureRuntime = "fixture_scylla_handoff_worker"

type mysqlScyllaHandoffFixture struct {
	recoveryFixture           *sqlRecoveryFixture
	cli                       *mysqlScyllaFixtureCLI
	candidate                 scylladb.MySQLScyllaCandidate
	admin                     *gocql.Session
	sourceAdmin, sourceReader *sql.DB
	intent                    scylladb.MySQLScyllaHandoffIntent
	recommissionRunnerSession string
}

func TestMySQLScyllaProjectMigrationHandoff(t *testing.T) {
	scenario := os.Getenv(scyllaHandoffScenarioEnv)
	if scenario == "" {
		t.Skip("requires fresh loopback MySQL and TLS ScyllaDB per authorize, abort or race scenario")
	}
	if scenario != "authorize" && scenario != "abort" && scenario != "race" {
		t.Fatal("set the handoff scenario to authorize, abort or race")
	}
	f := prepareMySQLScyllaHandoff(t)
	const authorize = string(scylladb.AuthorizeMySQLScyllaHandoff)
	const abort = string(scylladb.AbortMySQLScyllaHandoff)
	absentDigest := strings.Repeat("a", 64)
	f.rejectWorker(t, "", "", "", f.cli.config["VERIFY_USERNAME"], f.cli.config["VERIFY_PASSWORD"], "reserved for offline MySQL import")
	f.rejectWorker(t, f.intent.RuntimeRole, rand.Text(), absentDigest, "", "", "lacks an authorized handoff")
	f.rejectDecision(t, authorize, f.cli.source, f.intent, "unexpected role")
	f.sealStaging(t)
	f.rejectDecision(t, migrationScyllaHandoffVerify, "", f.intent, "decision was not committed")

	different := f.intent
	different.Stage.BatchID += "-wrong-binding"
	f.rejectDecision(t, authorize, f.cli.source, different, "source binding differs")
	different = f.intent
	different.Stage.TargetIdentitySHA256 = absentDigest
	f.rejectDecision(t, authorize, f.cli.source, different, "candidate identity differs")
	different = f.intent
	different.VerifiedStageSHA256 = absentDigest
	f.rejectDecision(t, authorize, f.cli.source, different, "independently verified receipt SHA-256")
	different = f.intent
	different.RuntimeRole = f.candidate.Reader
	f.rejectDecision(t, authorize, f.cli.source, different, "distinct from all migration roles")
	f.checkCandidateMutation(t)
	f.assertSourceFrozen(t)
	f.assertDecisionRows(t, 0)

	var receipt scylladb.MySQLScyllaHandoffReceipt
	var raw []byte
	if scenario == "race" {
		receipt, raw = f.race(t, authorize, abort)
	} else {
		action := authorize
		if scenario == "abort" {
			action = abort
		}
		var err error
		receipt, raw, err = f.decision(t.Context(), action, f.cli.source, f.intent)
		if err != nil || receipt.RuntimeWriterAuthorized != (scenario == "authorize") {
			t.Fatalf("terminal outcome differs from the requested decision: %+v %v", receipt, err)
		}
	}
	if receipt.Intent != f.intent || receipt.Kind != "mysql-scylladb-project-handoff" ||
		receipt.Scope != "isolated-settled-project-worker" || receipt.DecidedAt.IsZero() {
		t.Fatal("terminal decision did not bind the exact isolated migration")
	}
	f.assertDecisionRows(t, 1)
	f.assertReplay(t, migrationScyllaHandoffVerify, raw)
	authorization := fmt.Sprintf("%x", sha256.Sum256(raw))
	winning, losing, rejection := abort, authorize, "was aborted"
	if receipt.RuntimeWriterAuthorized {
		winning, losing, rejection = authorize, abort, "authorized to write"
		runtimePassword := f.provisionWorker(t)
		f.rejectWorker(t, "", "", "", f.intent.RuntimeRole, runtimePassword, "reserved for offline MySQL import")
		f.rejectWorker(t, f.intent.RuntimeRole, runtimePassword, absentDigest, "", "", "authorization differs")
		f.rejectWorker(t, f.candidate.Reader, f.cli.config["VERIFY_PASSWORD"], authorization, "", "", "dedicated role")
		f.rejectWorker(t, f.intent.RuntimeRole+"x", runtimePassword, authorization, "", "", "exact Worker role")
		withWrongSource := f
		wrongCLI := *f.cli
		wrongCLI.source = scyllaMigrationInvalidFixtureSecret
		withWrongSource.cli = &wrongCLI
		withWrongSource.rejectWorker(t, f.intent.RuntimeRole, runtimePassword, authorization, "", "", scyllaMigrationSourceEnv)
		f.runWorker(t, runtimePassword, authorization)
		f.assertSourceFrozen(t)
	} else {
		f.rejectWorker(t, f.intent.RuntimeRole, rand.Text(), authorization, "", "", "lacks an authorized handoff")
		// Restore the original writer only after matching the independent
		// reader's immutable terminal record byte-for-byte.
		f.unfreezeSource(t)
		mysqlExecFixture(t, f.sourceAdmin, "UPDATE projects SET name='source writer resumed' WHERE id=?", f.intent.Stage.ProjectID)
		var name string
		if err := f.sourceReader.QueryRowContext(t.Context(), "SELECT name FROM projects WHERE id=?", f.intent.Stage.ProjectID).Scan(&name); err != nil ||
			name != "source writer resumed" {
			t.Fatal("MySQL writer could not resume after the independently verified abort")
		}
	}
	f.assertReplay(t, winning, raw)
	f.assertReplay(t, migrationScyllaHandoffVerify, raw)
	f.rejectDecision(t, losing, scyllaMigrationInvalidFixtureSecret, f.intent, rejection)
	different = f.intent
	different.Stage.BatchID += "-other"
	f.rejectDecision(t, winning, "", different, "different terminal handoff intent")
	f.assertDecisionRows(t, 1)
}

func prepareMySQLScyllaHandoff(t *testing.T, prepare ...func(mysqlScyllaHandoffFixture)) mysqlScyllaHandoffFixture {
	t.Helper()
	return prepareMySQLScyllaStage(t, false, prepare...)
}

func prepareMySQLScyllaStage(t *testing.T, reportHistory bool, prepare ...func(mysqlScyllaHandoffFixture)) mysqlScyllaHandoffFixture {
	t.Helper()
	ctx := t.Context()
	settings := []string{"SOURCE_ADMIN_DSN", "SOURCE_READER_DSN", "HOST", "PORT", "DATACENTER", "SERVER_NAME", "CA_FILE",
		"KEYSPACE", "ADMIN_USERNAME", "ADMIN_PASSWORD", "STAGE_USERNAME", "STAGE_PASSWORD", "VERIFY_USERNAME", "VERIFY_PASSWORD"}
	config := make(map[string]string, len(settings))
	for _, name := range settings {
		config[name] = os.Getenv(scyllaMigrationFixturePrefix + name)
		if config[name] == "" {
			t.Fatalf("missing disposable fixture setting %s%s", scyllaMigrationFixturePrefix, name)
		}
	}
	host, hostErr := netip.ParseAddr(config["HOST"])
	port, portErr := strconv.Atoi(config["PORT"])
	if hostErr != nil || !host.IsLoopback() || portErr != nil || port < 1 || !strings.HasPrefix(config["KEYSPACE"], "mantis_test_") {
		t.Fatal("handoff requires a loopback ScyllaDB endpoint and a disposable mantis_test_ keyspace")
	}
	f := mysqlScyllaHandoffFixture{cli: newMySQLScyllaFixtureCLI(t, config),
		sourceAdmin: guardedBatchMySQL(t, config["SOURCE_ADMIN_DSN"]), sourceReader: guardedBatchMySQL(t, config["SOURCE_READER_DSN"])}
	if f.cli == nil {
		t.Fatal("the handoff fixture requires a built mantis-execution binary")
	}
	checkMySQLMongoSourceFixture(t, f.sourceAdmin, f.sourceReader)
	if err := (executionDatabase{driver: "mysql", mysql: config["SOURCE_ADMIN_DSN"]}).administer(ctx, "init", io.Discard); err != nil {
		t.Fatal(err)
	}
	cfg := scylladb.ConnectionConfig{Hosts: []string{config["HOST"]}, Port: port, DataCenter: config["DATACENTER"],
		Keyspace: config["KEYSPACE"], Username: config["ADMIN_USERNAME"], Password: config["ADMIN_PASSWORD"],
		CAFile: config["CA_FILE"], ServerName: config["SERVER_NAME"]}
	var err error
	f.admin, err = scylladb.OpenConnection(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(f.admin.Close)
	f.candidate = scylladb.MySQLScyllaCandidate{Administrator: cfg, Stager: config["STAGE_USERNAME"], Reader: config["VERIFY_USERNAME"]}
	var cache string
	if err := f.admin.QueryWithContext(ctx, "SELECT value FROM system.config WHERE name='permissions_validity_in_ms'").Scan(&cache); err != nil || cache != "0" {
		t.Fatal("the handoff fixture requires ScyllaDB started with permissions_validity_in_ms set to zero")
	}
	if empty, err := scylladb.AuditCatalog(ctx, f.admin, cfg.Keyspace); err != nil || empty.Version != 0 {
		t.Fatalf("handoff fixture requires an empty isolated ScyllaDB catalog: %+v %v", empty, err)
	}
	if _, err := scylladb.ApplyCatalog(ctx, f.admin, cfg.Keyspace, true); err != nil {
		t.Fatal(err)
	}
	seedMySQLScyllaProjectFixture(t, f.sourceAdmin, f.admin, f.candidate)
	for _, setup := range prepare {
		setup(f)
	}
	identity, err := scylladb.IdentifyMySQLScyllaCandidate(ctx, f.candidate)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := executionstorage.PlanMySQLMongoProjectExportWithHistory(ctx, f.sourceReader, myScyllaFixtureProject,
		scylladb.MySQLScyllaReportExportHistory(reportHistory))
	if err != nil {
		t.Fatal(err)
	}
	stage := scylladb.MySQLScyllaProjectMigration{BatchID: "scylla-handoff-fixture", ProjectID: plan.ProjectID,
		SourceIdentitySHA256: plan.SourceIdentitySHA256, SourceSHA256: plan.SourceSHA256, TargetIdentitySHA256: identity, ReportHistory: reportHistory}
	if plan.Version == executionstorage.MySQLMongoIssueDispatchExportVersion {
		f.cli.assertPlanAndIdentity(t, plan, stage)
	}
	mysqlExecFixture(t, f.sourceAdmin, `CREATE TABLE execution_mongodb_handoff_source_v1 (
		slot TINYINT UNSIGNED NOT NULL PRIMARY KEY CHECK (slot = 1), project_id VARCHAR(128) NOT NULL,
		batch_id VARCHAR(128) NOT NULL, source_identity_sha256 CHAR(64) NOT NULL,
		export_sha256 CHAR(64) NOT NULL, candidate_sha256 CHAR(64) NOT NULL) ENGINE=InnoDB`)
	mysqlExecFixture(t, f.sourceAdmin, `INSERT INTO execution_mongodb_handoff_source_v1
		(slot, project_id, batch_id, source_identity_sha256, export_sha256, candidate_sha256) VALUES (1, ?, ?, ?, ?, ?)`,
		stage.ProjectID, stage.BatchID, stage.SourceIdentitySHA256, stage.SourceSHA256, stage.TargetIdentitySHA256)
	mysqlExecFixture(t, f.sourceAdmin, "SET PERSIST super_read_only = ON")
	t.Cleanup(func() { f.unfreezeSource(t) })
	_, staged, err := f.cli.receipt(ctx, migrationScyllaStageAction, stage, f.cli.source)
	if err != nil {
		t.Fatal(err)
	}
	_, verified, err := f.cli.receipt(ctx, migrationScyllaVerifyAction, stage, scyllaMigrationInvalidFixtureSecret)
	if err != nil || !bytes.Equal(staged, verified) {
		t.Fatalf("independent reader could not reproduce the exact stage receipt: %v", err)
	}
	f.intent = scylladb.MySQLScyllaHandoffIntent{Stage: stage, RuntimeRole: scyllaHandoffFixtureRuntime,
		VerifiedStageSHA256: fmt.Sprintf("%x", sha256.Sum256(verified))}
	return f
}

func (f mysqlScyllaHandoffFixture) decision(ctx context.Context, action, source string, intent scylladb.MySQLScyllaHandoffIntent) (
	scylladb.MySQLScyllaHandoffReceipt, []byte, error,
) {
	attempt, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	args := append(mysqlScyllaFixtureArgs(action, intent.Stage),
		"-"+scyllaVerifiedStageFlag+"="+intent.VerifiedStageSHA256, "-"+scyllaRuntimeRoleFlag+"="+intent.RuntimeRole)
	cmd := exec.CommandContext(attempt, f.cli.binary, args...)
	cmd.Dir = f.cli.workdir
	cmd.Env = f.environment(source)
	raw, err := cmd.CombinedOutput()
	redactor := reverseHandoffFixtureRedactor(f.cli.secrets)
	if redactor.Replace(string(raw)) != string(raw) {
		return scylladb.MySQLScyllaHandoffReceipt{}, nil, errors.New("ScyllaDB handoff leaked a disposable fixture credential")
	}
	if err != nil {
		return scylladb.MySQLScyllaHandoffReceipt{}, nil, fmt.Errorf("ScyllaDB handoff %s failed: %w: %s", action, err, raw)
	}
	var receipt scylladb.MySQLScyllaHandoffReceipt
	if err := json.Unmarshal(raw, &receipt); err != nil {
		return scylladb.MySQLScyllaHandoffReceipt{}, nil, err
	}
	return receipt, raw, nil
}

func (f mysqlScyllaHandoffFixture) rejectDecision(t *testing.T, action, source string, intent scylladb.MySQLScyllaHandoffIntent, want string) {
	t.Helper()
	receipt, raw, err := f.decision(t.Context(), action, source, intent)
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 1 || !strings.Contains(err.Error(), want) || receipt.Kind != "" || len(raw) != 0 {
		t.Fatalf("expected handoff refusal containing %q: %+v %v", want, receipt, err)
	}
}

func (f mysqlScyllaHandoffFixture) assertReplay(t *testing.T, action string, want []byte) {
	t.Helper()
	if _, result, err := f.decision(t.Context(), action, "", f.intent); err != nil || !bytes.Equal(result, want) {
		t.Fatalf("source-free %s did not replay the exact terminal bytes: %v", action, err)
	}
}

func (f mysqlScyllaHandoffFixture) race(t *testing.T, authorize, abort string) (scylladb.MySQLScyllaHandoffReceipt, []byte) {
	t.Helper()
	type outcome struct {
		receipt scylladb.MySQLScyllaHandoffReceipt
		raw     []byte
		err     error
	}
	ready := make(chan struct{})
	results := make(chan outcome, 2)
	for _, action := range []string{authorize, abort} {
		go func() {
			<-ready
			receipt, raw, err := f.decision(t.Context(), action, f.cli.source, f.intent)
			results <- outcome{receipt: receipt, raw: raw, err: err}
		}()
	}
	close(ready)
	first, second := <-results, <-results
	if first.err != nil {
		first, second = second, first
	}
	if first.err != nil || second.err == nil || first.receipt.Kind == "" || second.receipt.Kind != "" {
		t.Fatalf("exactly one competing terminal decision must succeed: %+v %+v", first, second)
	}
	return first.receipt, first.raw
}

func (f mysqlScyllaHandoffFixture) assertSourceFrozen(t *testing.T) {
	t.Helper()
	var frozen, persisted bool
	err := f.sourceReader.QueryRowContext(t.Context(), `SELECT @@GLOBAL.super_read_only,
		EXISTS(SELECT 1 FROM performance_schema.persisted_variables WHERE LOWER(VARIABLE_NAME)='super_read_only' AND VARIABLE_VALUE='ON')`).
		Scan(&frozen, &persisted)
	if err != nil || !frozen || !persisted {
		t.Fatalf("the MySQL source escaped its persisted writer freeze: %v", err)
	}
	if _, err := f.sourceAdmin.ExecContext(t.Context(), "UPDATE projects SET name='must be rejected' WHERE id=?", f.intent.Stage.ProjectID); err == nil {
		t.Fatal("the original writer could mutate MySQL before a verified abort")
	}
}

func (f mysqlScyllaHandoffFixture) unfreezeSource(t *testing.T) {
	t.Helper()
	mysqlExecFixture(t, f.sourceAdmin, "RESET PERSIST IF EXISTS super_read_only")
	mysqlExecFixture(t, f.sourceAdmin, "SET GLOBAL super_read_only = OFF")
	mysqlExecFixture(t, f.sourceAdmin, "SET GLOBAL read_only = OFF")
}

func (f mysqlScyllaHandoffFixture) table(name string) string {
	return fmt.Sprintf("%q.mantis_execution_%s", f.candidate.Administrator.Keyspace, name)
}

func (f mysqlScyllaHandoffFixture) query(t *testing.T, statement string, args ...any) {
	t.Helper()
	if err := f.admin.QueryWithContext(t.Context(), statement, args...).Exec(); err != nil {
		t.Fatal(err)
	}
}

func (f mysqlScyllaHandoffFixture) assertDecisionRows(t *testing.T, want int) {
	t.Helper()
	var count int
	if err := f.admin.QueryWithContext(t.Context(), "SELECT count(*) FROM "+f.table("mysql_handoff")).Scan(&count); err != nil || count != want {
		t.Fatalf("expected %d durable candidate decision rows, got %d: %v", want, count, err)
	}
}

func (f mysqlScyllaHandoffFixture) sealStaging(t *testing.T) {
	t.Helper()
	stager := fmt.Sprintf("%q", f.candidate.Stager)
	f.query(t, "ALTER ROLE "+stager+" WITH LOGIN = false")
	for _, table := range []string{"mysql_stage_claim", "mysql_stage_rows", "run_commands", "mysql_run_aliases", "mysql_run_publications",
		"run_index", "run_index_buckets", "artifact_blobs", "artifact_chunks"} {
		f.query(t, "REVOKE MODIFY ON TABLE "+f.table(table)+" FROM "+stager)
	}
	f.query(t, fmt.Sprintf("REVOKE SELECT ON KEYSPACE %q FROM %s", f.candidate.Administrator.Keyspace, stager))
}

func (f mysqlScyllaHandoffFixture) checkCandidateMutation(t *testing.T) {
	t.Helper()
	ctx := t.Context()
	f.query(t, "INSERT INTO "+f.table("projects")+" (project_id) VALUES ('another-project')")
	f.rejectDecision(t, string(scylladb.AuthorizeMySQLScyllaHandoff), f.cli.source, f.intent, "one-project handoff scope")
	f.query(t, "DELETE FROM "+f.table("projects")+" WHERE project_id='another-project'")
	var batch gocql.UUID
	if err := f.admin.QueryWithContext(ctx, "SELECT batch_id FROM "+f.table("mysql_run_publications")+" WHERE project_id=?", f.intent.Stage.ProjectID).
		Scan(&batch); err != nil {
		t.Fatal(err)
	}
	var original []byte
	rows := f.table("mysql_stage_rows")
	if err := f.admin.QueryWithContext(ctx, "SELECT data FROM "+rows+" WHERE batch_id=? AND kind='log' AND position=3", batch).Scan(&original); err != nil {
		t.Fatal(err)
	}
	f.query(t, "UPDATE "+rows+" SET data=? WHERE batch_id=? AND kind='log' AND position=3", []byte("changed staged timeline"), batch)
	f.rejectDecision(t, string(scylladb.AuthorizeMySQLScyllaHandoff), f.cli.source, f.intent, "invalid")
	f.query(t, "UPDATE "+rows+" SET data=? WHERE batch_id=? AND kind='log' AND position=3", original, batch)
}
