// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"agentflow/internal/executionstorage"
	executionmongo "agentflow/internal/runstore/mongodb"

	"github.com/go-sql-driver/mysql"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

const mongoReverseHandoffFixtureJournal = "execution_mongodb_reverse_handoff"

func (f mysqlMongoHandoffFixture) testMongoMySQLReverseHandoff(t *testing.T, candidate reverseCandidateFixture,
	fence executionmongo.MySQLMongoReverseFenceIntent, stage executionstorage.MongoMySQLReverseCandidateIntent,
	verifiedStage []byte, oldRuntimeURI, mode string,
) {
	// The CI receipt retains source locations without test output. Keep this
	// fixture as the reporting boundary so a failed check identifies its step.
	if mode != "authorize" && mode != "abort" {
		t.Fatal("set the MongoDB reverse handoff mode to authorize or abort on fresh stores")
	}
	operatorDSN := prepareMongoMySQLReverseHandoffFixture(t, candidate)
	intent := executionstorage.MongoMySQLReverseHandoffIntent{Stage: stage, OperatorAccount: handoffFixtureOperator,
		RuntimeAccount: handoffFixtureRuntime, VerifiedStageSHA256: mongoReverseFixtureSHA(verifiedStage)}
	var staged executionstorage.MongoMySQLReverseCandidateReceipt
	if err := json.Unmarshal(verifiedStage, &staged); err != nil {
		t.Fatal("read the independently verified MongoDB reverse stage")
	}
	worker := newMongoMySQLReverseFixtureWorker(t, f.client.binary, candidate, operatorDSN)
	assertReverseHandoffRuntimeLocked(t, candidate)
	worker.reject(t, candidate.readerDSN, "", "", "", "worker", "fenced for offline staging")
	candidate.exec(t, `ALTER USER 'reverse_e2e_reader'@'%' ACCOUNT LOCK`)
	candidate.exec(t, `ALTER USER 'reverse_e2e_handoff'@'%' ACCOUNT UNLOCK`)
	f.grantMongoReverseWriteBlockInspector(t)

	f.rejectMongoMySQLReverseHandoff(t, candidate, operatorDSN, fence, intent, migrationMongoReverseAuthorize, false,
		"exact bound MySQL candidate and verified stage")
	otherTarget := intent
	otherTarget.Stage.Candidate.ServerUUID = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
	f.bindMongoReverseCandidateFixture(t, otherTarget)
	f.rejectMongoMySQLReverseHandoff(t, candidate, operatorDSN, fence, intent, migrationMongoReverseAuthorize, false,
		"exact bound MySQL candidate and verified stage")
	// The wrong marker belongs only to this disposable rejection probe.
	if _, err := f.admin.Collection(mongoHandoffFixtureFence).DeleteOne(t.Context(), bson.D{{Key: "_id", Value: "reverse-target"}}); err != nil {
		t.Fatal("remove the wrong-target marker from this disposable fixture")
	}
	f.bindMongoReverseCandidateFixture(t, intent)
	f.rejectMongoMySQLReverseHandoff(t, candidate, operatorDSN, fence, intent, migrationMongoReverseAuthorize, false,
		"exact native majority global write block")
	f.enableMongoReverseFixtureWriteBlock(t)
	wrong := intent
	wrong.VerifiedStageSHA256 = strings.Repeat("a", 64)
	f.rejectMongoMySQLReverseHandoff(t, candidate, operatorDSN, fence, wrong, migrationMongoReverseAuthorize, false,
		"independently verified stage receipt SHA-256")
	f.setArtifact(t, []byte{0x0b, 0x00, 0x0c})
	f.rejectMongoMySQLReverseHandoff(t, candidate, operatorDSN, fence, intent, migrationMongoReverseAuthorize, false,
		"snapshot or exact fence intent changed")
	f.setArtifact(t, []byte{0xfd, 0x00, 0xca})
	candidate.exec(t, `UPDATE run_artifact_blob_chunks SET data = X'00F62A00' WHERE run_id = 'reverse-fixture-native-run' AND sequence = 0`)
	f.rejectMongoMySQLReverseHandoff(t, candidate, operatorDSN, fence, intent, migrationMongoReverseAuthorize, false,
		"content differs from the exact typed MongoDB manifest")
	candidate.exec(t, `UPDATE run_artifact_blob_chunks SET data = X'00F72A00' WHERE run_id = 'reverse-fixture-native-run' AND sequence = 0`)
	assertMongoMySQLHandoffCount(t, candidate, 0)
	assertReverseHandoffRuntimeLocked(t, candidate)
	f.assertSourceFrozen(t)

	winning, losing := migrationMongoReverseAuthorize, migrationMongoReverseAbort
	if mode == "abort" {
		winning, losing = migrationMongoReverseAbort, migrationMongoReverseAuthorize
	}
	decision, err := f.mongoMySQLReverseHandoff(t, candidate, operatorDSN, fence, intent, winning, false)
	var receipt executionstorage.MongoMySQLReverseHandoffReceipt
	if err != nil || json.Unmarshal(decision, &receipt) != nil || receipt.Kind != "mongodb-mysql-reverse-handoff" ||
		receipt.RuntimeWriterAuthorized != (mode == "authorize") || receipt.Scope != "isolated-settled-project-worker" ||
		receipt.Source != stage.Source || receipt.VerifiedStageSHA256 != intent.VerifiedStageSHA256 ||
		receipt.CandidateIdentitySHA256 != staged.CandidateIdentitySHA256 || receipt.RuntimeAccount != intent.RuntimeAccount {
		t.Fatalf("MongoDB reverse handoff did not commit the exact isolated decision: %v", err)
	}
	assertMongoMySQLHandoffCount(t, candidate, 1)
	if replay, err := f.mongoMySQLReverseHandoff(t, candidate, operatorDSN, fence, intent, winning, true); err != nil || !bytes.Equal(replay, decision) {
		t.Fatalf("source-free MongoDB reverse handoff replay changed: %v", err)
	}
	refusal := "was authorized to write"
	if mode == "abort" {
		refusal = "handoff was aborted"
	}
	f.rejectMongoMySQLReverseHandoff(t, candidate, operatorDSN, fence, intent, losing, true, refusal)
	f.rejectMongoMySQLReverseHandoff(t, candidate, operatorDSN, fence, wrong, winning, true, "different handoff decision")
	candidate.exec(t, `ALTER USER 'reverse_e2e_handoff'@'%' ACCOUNT LOCK`)
	candidate.exec(t, `ALTER USER 'reverse_e2e_reader'@'%' ACCOUNT UNLOCK`)
	if verified, err := f.mongoMySQLReverseHandoff(t, candidate, operatorDSN, fence, intent, migrationMongoReverseHandoffVerify, true); err != nil || !bytes.Equal(verified, decision) {
		t.Fatalf("independent reader did not reproduce the MongoDB reverse decision: %v", err)
	}
	assertReverseHandoffRuntimeLocked(t, candidate)
	candidate.exec(t, `ALTER USER 'reverse_e2e_reader'@'%' ACCOUNT LOCK`)
	f.restoreReverseFixtureRuntime(t, oldRuntimeURI)
	f.rejectWorker(t, "", oldRuntimeURI, f.intent.Candidate.IdentitySHA256, fence.AuthorizationSHA256, "worker", "closed by its reverse source fence")
	assertSources := func() {
		t.Helper()
		f.assertMongoOldRuntimeWriteBlocked(t, oldRuntimeURI)
		f.assertSourceFrozen(t)
	}
	assertSources()
	candidate.exec(t, `ALTER USER 'reverse_e2e_runtime'@'%' ACCOUNT UNLOCK`)
	authSHA := mongoReverseFixtureSHA(decision)
	if mode == "abort" {
		worker.reject(t, "", candidate.runtimeDSN, staged.CandidateIdentitySHA256, authSHA, "worker", "lacks an authorized handoff")
		candidate.exec(t, `ALTER USER 'reverse_e2e_runtime'@'%' ACCOUNT LOCK`)
		assertReverseHandoffRuntimeLocked(t, candidate)
		assertSources()
		return
	}
	worker.reject(t, candidate.runtimeDSN, "", "", "", "worker", "fenced for offline staging")
	worker.reject(t, "", candidate.runtimeDSN, staged.CandidateIdentitySHA256, strings.Repeat("d", 64), "worker", "authorization receipt differs")
	worker.reject(t, "", candidate.runtimeDSN, staged.CandidateIdentitySHA256, authSHA, "api", "requires -role worker")
	candidateDatabase := quoteReverseCandidateFixtureName(candidate.binding.Database)
	candidate.exec(t, "GRANT UPDATE ON "+candidateDatabase+".run_artifacts TO 'reverse_e2e_runtime'@'%'")
	worker.reject(t, "", candidate.runtimeDSN, staged.CandidateIdentitySHA256, authSHA, "worker", "privileges outside its operation role")
	candidate.exec(t, "REVOKE UPDATE ON "+candidateDatabase+".run_artifacts FROM 'reverse_e2e_runtime'@'%'")
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	runReverse := worker.command(t, ctx, "", candidate.runtimeDSN, staged.CandidateIdentitySHA256, authSHA, "worker")
	runMySQLReverseCandidateWorker(t, ctx, runReverse, candidate, myMongoFixtureProject, mongoReverseHandoffFixtureJournal, worker.sanitize,
		assertSources)
	assertSources()
	assertMongoMySQLHandoffCount(t, candidate, 1)
	candidate.exec(t, `ALTER USER 'reverse_e2e_runtime'@'%' ACCOUNT LOCK`)
	t.Log("mongo_reverse_guarded_worker_handoff=verified")
}

func (f mysqlMongoHandoffFixture) grantMongoReverseWriteBlockInspector(t *testing.T) {
	t.Helper()
	const metadata = "user_writes_critical_sections"
	roles := f.createRole(t, "fixture_mongo_reverse_native_block_inspector", bson.A{mongoHandoffFixturePrivilege("config", metadata, "find")})
	account := f.intent.Candidate.Reader
	if err := f.admin.Client().Database(account.Database).RunCommand(t.Context(), bson.D{{Key: "grantRolesToUser", Value: account.User},
		{Key: "roles", Value: roles}, {Key: "writeConcern", Value: mongoHandoffFixtureMajority()}}).Err(); err != nil {
		t.Fatal("grant narrow MongoDB write block metadata read")
	}
}

func (f mysqlMongoHandoffFixture) bindMongoReverseCandidateFixture(t *testing.T, intent executionstorage.MongoMySQLReverseHandoffIntent) {
	t.Helper()
	candidate := intent.Stage.Candidate
	marker := bson.D{{Key: "_id", Value: "reverse-target"}, {Key: "candidate_server_uuid", Value: candidate.ServerUUID},
		{Key: "candidate_database", Value: candidate.Database}, {Key: "authorization_sha256", Value: intent.Stage.Source.AuthorizationSHA256},
		{Key: "fence_sha256", Value: intent.Stage.Source.FenceSHA256}, {Key: "reverse_source_sha256", Value: intent.Stage.Source.SourceSHA256},
		{Key: "verified_stage_sha256", Value: intent.VerifiedStageSHA256}}
	if err := f.admin.RunCommand(t.Context(), bson.D{{Key: "insert", Value: mongoHandoffFixtureFence}, {Key: "documents", Value: bson.A{marker}},
		{Key: "writeConcern", Value: mongoHandoffFixtureMajority()}}).Err(); err != nil {
		t.Fatal("store the disposable singleton MongoDB reverse target binding")
	}
}

func (f mysqlMongoHandoffFixture) enableMongoReverseFixtureWriteBlock(t *testing.T) {
	t.Helper()
	if err := f.admin.Client().Database("admin").RunCommand(t.Context(), bson.D{{Key: "setUserWriteBlockMode", Value: 1},
		{Key: "global", Value: true}}).Err(); err != nil {
		t.Fatalf("enable the native global MongoDB write block on the disposable source: %v", err)
	}
}

func (f mysqlMongoHandoffFixture) assertMongoOldRuntimeWriteBlocked(t *testing.T, uri string) {
	t.Helper()
	runtime, _ := mongoMigrationFixtureClient(t, uri, f.intent.Candidate.Database)
	_, err := runtime.Collection("execution_projects").UpdateOne(t.Context(), bson.D{{Key: "_id", Value: myMongoFixtureProject}},
		bson.D{{Key: "$set", Value: bson.D{{Key: "name", Value: "old Mongo writer unexpectedly accepted"}}}})
	var server mongo.ServerError
	if !errors.As(err, &server) || !server.HasErrorCode(371) {
		t.Fatal("recreated old runtime credential could not prove the native UserWritesBlocked refusal")
	}
}

func prepareMongoMySQLReverseHandoffFixture(t *testing.T, fixture reverseCandidateFixture) string {
	t.Helper()
	fixture.exec(t, `CREATE TABLE execution_mongodb_reverse_handoff (
		slot TINYINT UNSIGNED NOT NULL PRIMARY KEY CHECK (slot = 1), receipt JSON NOT NULL
	) ENGINE=InnoDB`)
	cfg, err := mysql.ParseDSN(fixture.runtimeDSN)
	if err != nil {
		t.Fatal("parse previously guarded candidate runtime credential")
	}
	cfg.User, cfg.Passwd = "reverse_e2e_handoff", rand.Text()
	fixture.exec(t, "CREATE USER 'reverse_e2e_handoff'@'%' IDENTIFIED BY '"+cfg.Passwd+"' ACCOUNT LOCK")
	db := quoteReverseCandidateFixtureName(fixture.binding.Database)
	for _, user := range []string{"reverse_e2e_handoff", "reverse_e2e_runtime"} {
		grantee := " TO '" + user + "'@'%'"
		fixture.exec(t, "GRANT SELECT ON "+db+".*"+grantee)
		fixture.exec(t, "GRANT SHOW DATABASES ON *.*"+grantee)
		fixture.exec(t, "GRANT SELECT ON performance_schema.threads"+grantee)
		fixture.exec(t, "GRANT SELECT ON performance_schema.replication_connection_configuration"+grantee)
		fixture.exec(t, "GRANT SELECT (User, Host, account_locked, Super_priv, Create_user_priv, Grant_priv) ON mysql.user"+grantee)
	}
	fixture.exec(t, "GRANT INSERT ON "+db+"."+mongoReverseHandoffFixtureJournal+" TO 'reverse_e2e_handoff'@'%'")
	fixture.exec(t, "GRANT INSERT, UPDATE, DELETE ON "+db+".engine_instances TO 'reverse_e2e_runtime'@'%'")
	fixture.exec(t, "GRANT UPDATE (name) ON "+db+".projects TO 'reverse_e2e_runtime'@'%'")
	return cfg.FormatDSN()
}

func assertMongoMySQLHandoffCount(t *testing.T, fixture reverseCandidateFixture, want int) {
	t.Helper()
	var count int
	if err := fixture.admin.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM "+mongoReverseHandoffFixtureJournal).Scan(&count); err != nil || count != want {
		t.Fatalf("expected %d terminal MongoDB reverse decisions, got %d: %v", want, count, err)
	}
}

func (f mysqlMongoHandoffFixture) mongoMySQLReverseHandoff(t *testing.T, candidate reverseCandidateFixture, operatorDSN string,
	fence executionmongo.MySQLMongoReverseFenceIntent, intent executionstorage.MongoMySQLReverseHandoffIntent, action string, noSources bool,
) ([]byte, error) {
	t.Helper()
	return f.mongoReverseCandidateWithHandoff(t, candidate, fence, intent.Stage, action, noSources, []string{
		reverseMySQLHandoffEnv + "=" + operatorDSN,
	}, []string{
		"-" + mongoReverseTargetOperatorFlag + "=" + intent.OperatorAccount,
		"-" + mongoReverseTargetRuntimeFlag + "=" + intent.RuntimeAccount,
		"-" + mongoReverseVerifiedStageFlag + "=" + intent.VerifiedStageSHA256,
	}, []string{operatorDSN})
}

func (f mysqlMongoHandoffFixture) rejectMongoMySQLReverseHandoff(t *testing.T, candidate reverseCandidateFixture, operatorDSN string,
	fence executionmongo.MySQLMongoReverseFenceIntent, intent executionstorage.MongoMySQLReverseHandoffIntent, action string, noSources bool, want string,
) {
	t.Helper()
	if body, err := f.mongoMySQLReverseHandoff(t, candidate, operatorDSN, fence, intent, action, noSources); err == nil || len(body) != 0 || !strings.Contains(err.Error(), want) {
		t.Fatalf("expected MongoDB reverse MySQL handoff refusal %q: %v", want, err)
	}
}

type mongoMySQLReverseFixtureWorker struct {
	binary, dir, secret string
	redactor            *strings.Replacer
}

func newMongoMySQLReverseFixtureWorker(t *testing.T, binary string, fixture reverseCandidateFixture, operator string) mongoMySQLReverseFixtureWorker {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, ".env"), nil, 0600); err != nil {
		t.Fatal("could not isolate the reverse MySQL Worker environment")
	}
	return mongoMySQLReverseFixtureWorker{binary: binary, dir: dir, secret: rand.Text(),
		redactor: reverseHandoffFixtureRedactor([]string{fixture.writerDSN, fixture.readerDSN, fixture.runtimeDSN, operator})}
}

func (w mongoMySQLReverseFixtureWorker) command(t *testing.T, ctx context.Context, generic, runtime, identity, auth, role string) *exec.Cmd {
	t.Helper()
	cmd := exec.CommandContext(ctx, w.binary, "-db-driver=mysql", "-role="+role, "-addr=127.0.0.1:0", "-workspaces="+t.TempDir())
	cmd.Dir, cmd.WaitDelay = w.dir, 2*time.Second
	cmd.Env = []string{"AGENTFLOW_MYSQL_DSN=" + generic, "AGENTFLOW_SESSION_SECRET=" + w.secret, "AGENTFLOW_CONTROL_TOKEN=" + rand.Text(),
		"AGENTFLOW_SCHEDULER_ENABLED=false", "AGENTFLOW_API_URL=http://127.0.0.1:1", "AGENTFLOW_DRAIN_TIMEOUT=2s", "AGENTFLOW_INSTANCE_ID=" + handoffFixtureInstanceID,
		"MANTIS_EXECUTION_MYSQL_REVERSE_RUNTIME_DSN=" + runtime, "MANTIS_EXECUTION_MYSQL_REVERSE_RUNTIME_CANDIDATE_SHA256=" + identity,
		"MANTIS_EXECUTION_MYSQL_REVERSE_RUNTIME_AUTHORIZATION_SHA256=" + auth}
	return cmd
}

func (w mongoMySQLReverseFixtureWorker) sanitize(body []byte) string {
	return w.redactor.Replace(string(body))
}

func (w mongoMySQLReverseFixtureWorker) reject(t *testing.T, generic, runtime, identity, auth, role, want string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	body, err := w.command(t, ctx, generic, runtime, identity, auth, role).CombinedOutput()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 1 || ctx.Err() != nil || !bytes.Contains(body, []byte(want)) {
		t.Fatalf("expected native MySQL runtime refusal %q: %v %s", want, err, w.sanitize(body))
	}
	if w.sanitize(body) != string(body) {
		t.Fatal("native MySQL runtime refusal logged fixture credentials")
	}
}
