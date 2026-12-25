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
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"agentflow/internal/executionstorage"
	executionmongo "agentflow/internal/runstore/mongodb"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

const (
	mongoHandoffFixtureFence    = "execution_mysql_migration_runtime_fence_v1"
	mongoHandoffFixtureRuntime  = "fixture_mysql_mongodb_runtime"
	mongoHandoffFixtureInstance = "fixture-mysql-mongodb-guarded-worker"
)

func installMySQLMongoFixtureRuntimeFence(t *testing.T, db *mongo.Database, candidate executionmongo.MySQLMongoCandidate) {
	t.Helper()
	ctx := t.Context()
	if err := db.RunCommand(ctx, bson.D{{Key: "create", Value: mongoHandoffFixtureFence},
		{Key: "writeConcern", Value: mongoHandoffFixtureMajority()}}).Err(); err != nil {
		t.Fatal("could not install the disposable MongoDB execution fence")
	}
	record := bson.D{{Key: "_id", Value: "candidate"}, {Key: "candidate_identity_sha256", Value: candidate.IdentitySHA256},
		{Key: "journal_database", Value: candidate.JournalDatabase}}
	if err := db.RunCommand(ctx, bson.D{{Key: "insert", Value: mongoHandoffFixtureFence},
		{Key: "documents", Value: bson.A{record}}, {Key: "writeConcern", Value: mongoHandoffFixtureMajority()}}).Err(); err != nil {
		t.Fatal("could not persist the disposable MongoDB execution fence")
	}
}

func mongoHandoffFixtureMajority() bson.D {
	return bson.D{{Key: "w", Value: "majority"}, {Key: "j", Value: true}}
}

type mysqlMongoHandoffFixture struct {
	client                    *mysqlMongoMigrationFixtureCLI
	admin                     *mongo.Database
	stage                     *mongo.Database
	journal                   *mongo.Collection
	sourceAdmin, sourceReader *sql.DB
	intent                    executionmongo.MySQLMongoHandoffIntent
}

func TestMySQLMongoProjectMigrationHandoff(t *testing.T) {
	scenario := os.Getenv("MANTIS_EXECUTION_TEST_MYSQL_MONGODB_HANDOFF_SCENARIO")
	if scenario == "" {
		t.Skip("requires fresh dedicated handoff fixtures per authorize, abort or race scenario")
	}
	if scenario != "authorize" && scenario != "abort" && scenario != "race" {
		t.Fatal("use a fresh dedicated fixture for authorize, abort or race")
	}
	f := prepareMySQLMongoHandoffFixture(t, scenario)
	const verifyAction = migrationMongoHandoffVerify
	const authorizeAction = string(executionmongo.AuthorizeMySQLMongoHandoff)
	const abortAction = string(executionmongo.AbortMySQLMongoHandoff)
	f.rejectWorker(t, f.client.reader, "", "", "", "worker", "exact guarded runtime startup")
	f.rejectWorker(t, "", f.client.reader, f.intent.Candidate.IdentitySHA256, strings.Repeat("a", 64), "worker", "lacks an authorized handoff")
	f.rejectDecision(t, verifyAction, "", "decision was not committed")
	f.rejectDecision(t, authorizeAction, f.client.source, "outside its dedicated scope")
	f.narrowStager(t)
	f.rejectDecision(t, authorizeAction, mongoMigrationInvalidFixtureSecret, "could not connect to the original MySQL")
	wrongBinding := f.intent
	wrongBinding.Stage.BatchID += "-not-bound-by-source"
	if _, _, err := f.decision(t, authorizeAction, f.client.source, wrongBinding); err == nil ||
		!strings.Contains(err.Error(), "source binding differs") {
		t.Fatalf("a second handoff intent reached the candidate without its exact source binding: %v", err)
	}
	if scenario == "abort" {
		f.rejectDecision(t, authorizeAction, f.client.source, "outside the one-project")
	} else {
		wrongProof := f.intent
		wrongProof.VerifiedStageSHA256 = strings.Repeat("b", 64)
		if _, _, err := f.decision(t, authorizeAction, f.client.source, wrongProof); err == nil ||
			!strings.Contains(err.Error(), "independently verified receipt SHA-256") {
			t.Fatalf("a wrong independent proof reached the authorization decision: %v", err)
		}
		f.setArtifact(t, []byte{12, 0, 9})
		f.rejectDecision(t, authorizeAction, f.client.source, "native candidate data differs")
		f.setArtifact(t, []byte{0xfd, 0x00, 0xca})
		f.decisionValidator(t, bson.D{{Key: "kind", Value: bson.D{{Key: "$ne", Value: "mysql-mongodb-project-handoff"}}}})
		f.rejectDecision(t, authorizeAction, f.client.source, "candidate write failed")
		f.decisionValidator(t, bson.D{})
	}
	f.assertSourceFrozen(t)
	f.assertDecisionCount(t, 0)

	var receipt executionmongo.MySQLMongoHandoffReceipt
	var raw []byte
	if scenario == "race" {
		receipt, raw = f.raceDecision(t, authorizeAction, abortAction)
	} else {
		action := authorizeAction
		if scenario == "abort" {
			action = abortAction
		}
		var err error
		receipt, raw, err = f.decision(t, action, f.client.source, f.intent)
		if err != nil {
			t.Fatal(err)
		}
		if receipt.RuntimeWriterAuthorized != (scenario == "authorize") {
			t.Fatal("terminal outcome differs from the exact requested decision")
		}
	}
	if receipt.Intent != f.intent || receipt.Kind != "mysql-mongodb-project-handoff" ||
		receipt.Scope != "isolated-settled-project-worker" || receipt.DecidedAt.IsZero() {
		t.Fatal("terminal decision did not bind the exact isolated migration")
	}
	f.assertDecisionCount(t, 1)
	authorizationSHA := fmt.Sprintf("%x", sha256.Sum256(raw))
	winning, losing, rejection := abortAction, authorizeAction, "was aborted"
	if receipt.RuntimeWriterAuthorized {
		winning, losing, rejection = authorizeAction, abortAction, "authorized to write"
		f.rejectWorker(t, "", f.client.reader, f.intent.Candidate.IdentitySHA256, authorizationSHA, "worker", "exact dedicated operation login")
		runtimeURI := f.installRuntime(t)
		f.rejectWorker(t, runtimeURI, "", "", "", "worker", "exact guarded runtime startup")
		f.rejectWorker(t, "", runtimeURI, f.intent.Candidate.IdentitySHA256, strings.Repeat("a", 64), "worker", "authorization differs")
		f.rejectWorker(t, "", runtimeURI, f.intent.Candidate.IdentitySHA256, authorizationSHA, "api", "requires -role worker")
		f.runWorker(t, runtimeURI, authorizationSHA)
	} else {
		f.rejectWorker(t, "", f.client.reader, f.intent.Candidate.IdentitySHA256, authorizationSHA, "worker", "lacks an authorized handoff")
		// Resume the unmodified source authority only after an independent
		// account reads the exact audited terminal abort.
		f.assertExactDecision(t, verifyAction, raw)
		f.unfreezeSource(t)
		mysqlExecFixture(t, f.sourceAdmin, "UPDATE projects SET name = 'source writer resumed' WHERE id = ?", myMongoFixtureProject)
		var name string
		if err := f.sourceReader.QueryRowContext(t.Context(), "SELECT name FROM projects WHERE id = ?", myMongoFixtureProject).Scan(&name); err != nil || name != "source writer resumed" {
			t.Fatal("original MySQL writer did not resume after the audited abort")
		}
	}
	f.rejectDecision(t, losing, mongoMigrationInvalidFixtureSecret, rejection)
	f.assertExactDecision(t, winning, raw)
	f.assertExactDecision(t, verifyAction, raw)
	wrong := f.intent
	wrong.Stage.BatchID += "-other"
	if report, payload, err := f.decision(t, winning, mongoMigrationInvalidFixtureSecret, wrong); err == nil ||
		!strings.Contains(err.Error(), "different handoff intent") || report.Kind != "" || len(payload) != 0 {
		t.Fatal("a different batch replayed the durable handoff")
	}
	f.assertDecisionCount(t, 1)
	if scenario == "authorize" {
		assertLegacyMySQLMongoHandoffWire(t, f.intent, receipt.DecidedAt, raw)
		f.assertNoNativeInsightRows(t)
		f.assertSourceFrozen(t)
		t.Log("mongo_forward_legacy_insight_handoff=byte_compatible")
	}
}

func TestMySQLMongoProjectMigrationHandoffHistory(t *testing.T) {
	mode := os.Getenv("MANTIS_EXECUTION_TEST_MYSQL_MONGODB_HANDOFF_HISTORY")
	if mode == "" {
		t.Skip("requires a fresh authenticated handoff fixture per history version or populated rejection")
	}
	if mode != "v1" && mode != "v2" && mode != "v2-populated" {
		t.Fatal("use v1, v2, or v2-populated with a fresh dedicated fixture")
	}
	f := prepareMySQLMongoHandoffFixture(t, "history-"+mode)
	f.narrowStager(t)
	const authorize = string(executionmongo.AuthorizeMySQLMongoHandoff)
	frozenRaw, err := f.client.run(t.Context(), migrationMongoVerifyAction, f.intent.Stage, f.client.source, "-"+mongoVerifyFrozenSourceFlag)
	var frozen executionmongo.MySQLMongoFrozenSourceVerification
	wantVersion, wantMRs := executionstorage.MySQLMongoMRHistoryVersion, 0
	if mode != "v1" {
		wantVersion = executionstorage.MySQLMongoMRLineageVersion
	}
	if mode == "v2-populated" {
		wantMRs = 1
	}
	if err != nil || json.Unmarshal(frozenRaw, &frozen) != nil || frozen.Stage.MRHistoryVersion != wantVersion ||
		frozen.Stage.MRHistoryRowCount != wantMRs || frozen.Stage.InsightHistoryVersion == 0 ||
		frozen.Stage.InsightHistoryRowCount != 0 || frozen.Stage.IssueRosterRowCount != 1 || frozen.TargetWriteAuthorized {
		t.Fatalf("incorrect approved immutable history input: %+v %v", frozen, err)
	}
	wrong := f.intent
	wrong.VerifiedStageSHA256 = strings.Repeat("b", 64)
	if _, raw, err := f.decision(t, authorize, f.client.source, wrong); err == nil || len(raw) != 0 ||
		!strings.Contains(err.Error(), "independently verified receipt SHA-256") {
		t.Fatalf("different stage approval authorized history: %v", err)
	}
	if mode == "v2-populated" {
		// The typed archive is genuinely nonempty. It still cannot stand in
		// for the uncopied operational MongoDB MR ledger.
		f.rejectDecision(t, authorize, f.client.source, "relation mr_delivery_states contains data outside")
		f.assertSourceFrozen(t)
		f.assertDecisionCount(t, 0)
		return
	}
	if mode == "v2" {
		for _, row := range []struct{ query, cleanup, want string }{
			{
				query:   "INSERT INTO mr_delivery_states (mr_project,mr_iid,issue_id,state) VALUES ('hidden/review',1,'unlinked-source-issue','opened')",
				cleanup: "DELETE FROM mr_delivery_states WHERE mr_project='hidden/review'",
				want:    "relation mr_delivery_states contains data outside",
			},
			{
				query:   "INSERT INTO repositories (id,project_id,payload) VALUES ('unsupported-repository','unrelated-sql-project','{}')",
				cleanup: "DELETE FROM repositories WHERE id='unsupported-repository'",
				want:    "relation repositories contains data outside",
			},
			{
				query:   "INSERT INTO insight_sources (id,project_id,token_hash,payload) SELECT 'unused-insight-source',id,REPEAT('e',64),'{}' FROM projects",
				cleanup: "DELETE FROM insight_sources WHERE id='unused-insight-source'",
				want:    "relation insight_sources contains data outside",
			},
			{
				query:   "INSERT INTO issues (id,project_id,payload) SELECT 'added-source-issue',id,JSON_OBJECT('id','added-source-issue','projectId',id) FROM projects",
				cleanup: "DELETE FROM issues WHERE id='added-source-issue'",
				want:    "source digest changed",
			},
		} {
			f.unfreezeSource(t)
			mysqlExecFixture(t, f.sourceAdmin, row.query)
			mysqlExecFixture(t, f.sourceAdmin, "SET PERSIST super_read_only = ON")
			f.rejectDecision(t, authorize, f.client.source, row.want)
			f.assertDecisionCount(t, 0)
			f.unfreezeSource(t)
			mysqlExecFixture(t, f.sourceAdmin, row.cleanup)
			mysqlExecFixture(t, f.sourceAdmin, "SET PERSIST super_read_only = ON")
		}
	}
	receipt, raw, err := f.decision(t, authorize, f.client.source, f.intent)
	if err != nil || !receipt.RuntimeWriterAuthorized || receipt.Intent != f.intent ||
		receipt.Scope != "isolated-settled-project-worker" || receipt.Version != 1 {
		t.Fatalf("failed to authorize the existing bounded Worker using a history-qualified proof: %+v %v", receipt, err)
	}
	f.assertDecisionCount(t, 1)
	f.assertExactDecision(t, authorize, raw)
	f.assertExactDecision(t, migrationMongoHandoffVerify, raw)
	f.assertSourceFrozen(t)
	authSHA := fmt.Sprintf("%x", sha256.Sum256(raw))
	runtimeURI := f.installRuntime(t)
	f.rejectWorker(t, "", runtimeURI, f.intent.Candidate.IdentitySHA256, authSHA, "api", "requires -role worker")
	f.runWorker(t, runtimeURI, authSHA)
	f.assertExactDecision(t, migrationMongoHandoffVerify, raw)
}

func prepareMySQLMongoHandoffFixture(t *testing.T, scenario string) mysqlMongoHandoffFixture {
	t.Helper()
	ctx := t.Context()
	const prefix = "MANTIS_EXECUTION_TEST_MYSQL_MONGODB_"
	config := make(map[string]string)
	for _, name := range []string{"SOURCE_ADMIN_DSN", "SOURCE_READER_DSN", "MONGO_ADMIN_URI", "MONGO_STAGER_URI", "MONGO_READER_URI", "DATABASE", "JOURNAL_DATABASE"} {
		config[name] = os.Getenv(prefix + name)
		if config[name] == "" {
			t.Fatalf("missing disposable fixture setting %s%s", prefix, name)
		}
	}
	if !strings.HasPrefix(config["DATABASE"], "mantis_test_") ||
		!strings.HasPrefix(config["JOURNAL_DATABASE"], "mantis_test_") || config["DATABASE"] == config["JOURNAL_DATABASE"] {
		t.Fatal("MongoDB handoff fixtures require distinct mantis_test_ database names")
	}
	f := mysqlMongoHandoffFixture{
		sourceAdmin: guardedBatchMySQL(t, config["SOURCE_ADMIN_DSN"]), sourceReader: guardedBatchMySQL(t, config["SOURCE_READER_DSN"]),
	}
	checkMySQLMongoSourceFixture(t, f.sourceAdmin, f.sourceReader)
	admin, adminAccount := mongoMigrationFixtureClient(t, config["MONGO_ADMIN_URI"], config["DATABASE"])
	stage, stageAccount := mongoMigrationFixtureClient(t, config["MONGO_STAGER_URI"], config["DATABASE"])
	_, readerAccount := mongoMigrationFixtureClient(t, config["MONGO_READER_URI"], config["DATABASE"])
	f.admin, f.stage = admin, stage
	verifyMongoMigrationFixtureEmpty(t, admin)
	if err := (executionDatabase{driver: "mysql", mysql: config["SOURCE_ADMIN_DSN"]}).administer(ctx, "init", bytes.NewBuffer(nil)); err != nil {
		t.Fatal(err)
	}
	if _, err := executionmongo.ApplyExecutionCatalog(ctx, admin, true); err != nil {
		t.Fatal(err)
	}
	journal := admin.Client().Database(config["JOURNAL_DATABASE"])
	if err := journal.RunCommand(ctx, bson.D{{Key: "create", Value: myMongoFixtureJournal},
		{Key: "writeConcern", Value: mongoHandoffFixtureMajority()}}).Err(); err != nil {
		t.Fatal("could not install disposable handoff journal")
	}
	f.journal = journal.Collection(myMongoFixtureJournal)
	seedMySQLMongoProjectFixture(t, f.sourceAdmin, admin)
	historicalHTTP := scenario == "mr-http-empty" || scenario == "mr-http-populated"
	if scenario == "issue-dispatch" || scenario == "mr-original-delivery" || historicalHTTP {
		seedMySQLMongoIssueDispatch(t, f.sourceAdmin, admin)
	}
	if scenario != "abort" {
		mysqlExecFixture(t, f.sourceAdmin, "DELETE FROM projects WHERE id = 'unrelated-sql-project'")
	}
	identity, err := executionmongo.IdentifyMySQLMongoCandidate(ctx, admin, journal.Name())
	if err != nil {
		t.Fatal(err)
	}
	candidate := executionmongo.MySQLMongoCandidate{Database: admin.Name(), JournalDatabase: journal.Name(), IdentitySHA256: identity,
		Administrator: adminAccount, Stager: stageAccount, Reader: readerAccount}
	f.client = newMySQLMongoMigrationFixtureCLI(t, config, candidate)
	if f.client == nil {
		t.Fatal("the handoff fixture requires the native mantis-execution binary")
	}
	var history executionstorage.MySQLMongoOfflineHistory
	var stageFlags []string
	if scenario == "mr-original-delivery" || historicalHTTP {
		if scenario != "mr-http-empty" {
			seedMySQLMongoOriginalDelivery(t, f)
		}
		if historicalHTTP {
			seedMongoHistoricalMRReportAccess(t, f, scenario == "mr-http-populated")
		}
		history.MRRepositoryAnchors = true
		stageFlags = []string{"-" + mongoMRRepositoryAnchorsFlag}
	}
	if strings.HasPrefix(scenario, "history-") {
		history.MR = scenario == "history-v1"
		history.MRLineage = !history.MR
		history.Insight, history.IssueRoster = true, true
		stageFlags = []string{"-" + mongoInsightHistoryFlag, "-" + mongoIssueRosterFlag}
		if history.MR {
			stageFlags = append(stageFlags, "-"+mongoMRHistoryFlag)
		} else {
			stageFlags = append(stageFlags, "-"+mongoMRLineageFlag)
		}
		mysqlExecFixture(t, f.sourceAdmin, "UPDATE issues SET payload=JSON_OBJECT('id',id,'projectId',project_id) WHERE id=?", myMongoFixtureIssue)
		if scenario == "history-v2-populated" {
			mysqlExecFixture(t, f.sourceAdmin, `INSERT INTO mr_delivery_states (mr_project,mr_iid,issue_id,state)
				VALUES ('gitlab:reviews.example.test/team/repository',3,?,'opened')`, myMongoFixtureIssue)
		}
	}
	if scenario == "insight-coverage" {
		history.Insight = true
		stageFlags = []string{"-" + mongoInsightHistoryFlag}
		seedMySQLMongoHandoffInsight(t, f.sourceAdmin, myMongoFixtureProject)
	}
	plan, err := executionstorage.PlanMySQLMongoProjectExportWithHistory(ctx, f.sourceReader, myMongoFixtureProject, history)
	if err != nil {
		t.Fatal(err)
	}
	intent := executionmongo.MySQLMongoProjectMigration{BatchID: "mongo-handoff-fixture", ProjectID: plan.ProjectID,
		SourceIdentitySHA256: plan.SourceIdentitySHA256, SourceSHA256: plan.SourceSHA256, TargetIdentitySHA256: identity}
	if scenario == "issue-dispatch" {
		if plan.Version != executionstorage.MySQLMongoIssueDispatchExportVersion || plan.Counts.RootRuns != 2 ||
			plan.Counts.IssueDispatchAttempts != 4 || plan.Counts.IssueDispatchTasks != 2 {
			t.Fatalf("the v2 plan omitted original Run, attempt, or Task rows: %+v", plan)
		}
		f.client.planAndIdentity(t, plan, intent)
	}
	installMySQLMongoFixtureRuntimeFence(t, admin, candidate)
	mysqlExecFixture(t, f.sourceAdmin, `CREATE TABLE execution_mongodb_handoff_source_v1 (
		slot TINYINT UNSIGNED NOT NULL PRIMARY KEY CHECK (slot = 1), project_id VARCHAR(128) NOT NULL,
		batch_id VARCHAR(128) NOT NULL, source_identity_sha256 CHAR(64) NOT NULL,
		export_sha256 CHAR(64) NOT NULL, candidate_sha256 CHAR(64) NOT NULL) ENGINE=InnoDB`)
	mysqlExecFixture(t, f.sourceAdmin, `INSERT INTO execution_mongodb_handoff_source_v1
		(slot, project_id, batch_id, source_identity_sha256, export_sha256, candidate_sha256) VALUES (1, ?, ?, ?, ?, ?)`,
		intent.ProjectID, intent.BatchID, intent.SourceIdentitySHA256, intent.SourceSHA256, intent.TargetIdentitySHA256)
	mysqlExecFixture(t, f.sourceAdmin, "SET PERSIST super_read_only = ON")
	t.Cleanup(func() { f.unfreezeSource(t) })
	stageRaw, err := f.client.run(ctx, migrationMongoStageAction, intent, f.client.source, stageFlags...)
	if err != nil {
		t.Fatal(err)
	}
	verified, err := f.client.run(ctx, migrationMongoVerifyAction, intent, mongoMigrationInvalidFixtureSecret)
	if err != nil || !bytes.Equal(stageRaw, verified) {
		t.Fatalf("the independent candidate reader could not verify the exact stage: %v", err)
	}
	f.intent = executionmongo.MySQLMongoHandoffIntent{Stage: intent, Candidate: candidate,
		VerifiedStageSHA256: fmt.Sprintf("%x", sha256.Sum256(verified)),
		RuntimeAccount:      executionmongo.MongoMigrationAccount{User: mongoHandoffFixtureRuntime, Database: "admin"}}
	return f
}

func (f mysqlMongoHandoffFixture) decision(t *testing.T, action, source string, intent executionmongo.MySQLMongoHandoffIntent, extra ...string) (executionmongo.MySQLMongoHandoffReceipt, []byte, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	flags := append(mysqlMongoMigrationCLIArgs(action, intent.Candidate, intent.Stage),
		"-"+mongoRuntimeAccountFlag+"="+mongoMigrationFixtureAccount(intent.RuntimeAccount),
		"-"+mongoVerifiedStageFlag+"="+intent.VerifiedStageSHA256)
	if intent.FrozenInsightSHA256 != "" {
		flags = append(flags, "-"+mongoHandoffInsightSHAFlag+"="+intent.FrozenInsightSHA256)
	}
	flags = append(flags, extra...)
	cmd := exec.CommandContext(ctx, f.client.binary, flags...)
	cmd.Dir = f.client.workdir
	cmd.Env = []string{"MANTIS_MONGODB_URI=", "MANTIS_MONGODB_DATABASE=", mongoMigrationSourceEnv + "=" + source,
		mongoMigrationHandoffEnv + "=" + f.client.stager, mongoMigrationReaderEnv + "=" + f.client.reader}
	raw, err := f.client.output(cmd)
	var receipt executionmongo.MySQLMongoHandoffReceipt
	if err != nil {
		return receipt, nil, err
	}
	if err := json.Unmarshal(raw, &receipt); err != nil {
		return receipt, nil, err
	}
	return receipt, raw, nil
}

func (f mysqlMongoHandoffFixture) rejectDecision(t *testing.T, action, source, want string) {
	t.Helper()
	if receipt, raw, err := f.decision(t, action, source, f.intent); err == nil || !strings.Contains(err.Error(), want) ||
		receipt.Kind != "" || len(raw) != 0 {
		t.Fatalf("expected handoff failure %q without receipt: %v", want, err)
	}
}

func (f mysqlMongoHandoffFixture) assertExactDecision(t *testing.T, action string, expected []byte) {
	t.Helper()
	if _, raw, err := f.decision(t, action, mongoMigrationInvalidFixtureSecret, f.intent); err != nil || !bytes.Equal(raw, expected) {
		t.Fatalf("source-free decision replay differed from the exact committed receipt: %v", err)
	}
}

func (f mysqlMongoHandoffFixture) raceDecision(t *testing.T, actions ...string) (executionmongo.MySQLMongoHandoffReceipt, []byte) {
	t.Helper()
	type outcome struct {
		receipt executionmongo.MySQLMongoHandoffReceipt
		raw     []byte
		err     error
	}
	ready, results := make(chan struct{}), make(chan outcome, 2)
	for _, action := range actions {
		go func() {
			<-ready
			receipt, raw, err := f.decision(t, action, f.client.source, f.intent)
			results <- outcome{receipt, raw, err}
		}()
	}
	close(ready)
	a, b := <-results, <-results
	if a.err != nil {
		a, b = b, a
	}
	if a.err != nil || b.err == nil || len(b.raw) != 0 {
		t.Fatalf("expected only one concurrent terminal decision: %v, %v", a.err, b.err)
	}
	return a.receipt, a.raw
}

func (f mysqlMongoHandoffFixture) setArtifact(t *testing.T, data []byte) {
	t.Helper()
	result, err := f.admin.Collection("execution_run_artifact_chunks").UpdateOne(t.Context(),
		bson.D{{Key: "_id.sequence", Value: 1}}, bson.D{{Key: "$set", Value: bson.D{{Key: "data", Value: data}}}})
	if err != nil || result.ModifiedCount != 1 {
		t.Fatal("could not change one isolated artifact chunk")
	}
}

func (f mysqlMongoHandoffFixture) decisionValidator(t *testing.T, validator bson.D) {
	t.Helper()
	if err := f.journal.Database().RunCommand(t.Context(), bson.D{{Key: "collMod", Value: myMongoFixtureJournal},
		{Key: "validator", Value: validator}, {Key: "writeConcern", Value: mongoHandoffFixtureMajority()}}).Err(); err != nil {
		t.Fatal("could not set the disposable MongoDB handoff command failure probe")
	}
}

func (f mysqlMongoHandoffFixture) assertDecisionCount(t *testing.T, want int64) {
	t.Helper()
	if count, err := f.journal.CountDocuments(t.Context(), bson.D{{Key: "_id", Value: "handoff"}}); err != nil || count != want {
		t.Fatalf("want %d terminal handoff records, got %d: %v", want, count, err)
	}
}

func (f mysqlMongoHandoffFixture) assertSourceFrozen(t *testing.T) {
	t.Helper()
	var frozen bool
	err := f.sourceAdmin.QueryRowContext(t.Context(), `SELECT @@GLOBAL.super_read_only AND EXISTS (
		SELECT 1 FROM performance_schema.persisted_variables WHERE VARIABLE_NAME = 'super_read_only' AND UPPER(VARIABLE_VALUE) IN ('ON', '1'))`).Scan(&frozen)
	if err != nil || !frozen {
		t.Fatal("original MySQL lost its durable writer fence")
	}
	if _, err := f.sourceAdmin.ExecContext(t.Context(), "UPDATE projects SET name = 'unexpected source write' WHERE id = ?", myMongoFixtureProject); err == nil {
		t.Fatal("original MySQL accepted a write through the durable handoff fence")
	}
}

func (f mysqlMongoHandoffFixture) unfreezeSource(t *testing.T) {
	t.Helper()
	mysqlExecFixture(t, f.sourceAdmin, "RESET PERSIST IF EXISTS super_read_only")
	mysqlExecFixture(t, f.sourceAdmin, "SET GLOBAL super_read_only = OFF")
	mysqlExecFixture(t, f.sourceAdmin, "SET GLOBAL read_only = OFF")
}

func mongoHandoffFixturePrivilege(database, collection string, actions ...string) bson.D {
	return bson.D{{Key: "resource", Value: bson.D{{Key: "db", Value: database}, {Key: "collection", Value: collection}}},
		{Key: "actions", Value: actions}}
}

func (f mysqlMongoHandoffFixture) commonPrivileges() bson.A {
	c := f.intent.Candidate
	return bson.A{
		mongoHandoffFixturePrivilege(c.Database, "", "find", "listCollections", "listIndexes"),
		mongoHandoffFixturePrivilege(c.JournalDatabase, "", "find", "listCollections", "listIndexes"),
		bson.D{{Key: "resource", Value: bson.D{{Key: "cluster", Value: true}}},
			{Key: "actions", Value: []string{"getCmdLineOpts", "listDatabases", "viewUser"}}},
	}
}

func (f mysqlMongoHandoffFixture) createRole(t *testing.T, name string, privileges bson.A) bson.A {
	t.Helper()
	admin := f.admin.Client().Database("admin")
	if err := admin.RunCommand(t.Context(), bson.D{{Key: "createRole", Value: name}, {Key: "privileges", Value: privileges},
		{Key: "roles", Value: bson.A{}}, {Key: "writeConcern", Value: mongoHandoffFixtureMajority()}}).Err(); err != nil {
		t.Fatal("could not create the exact disposable MongoDB handoff role")
	}
	return bson.A{bson.D{{Key: "role", Value: name}, {Key: "db", Value: "admin"}}}
}

func (f mysqlMongoHandoffFixture) narrowStager(t *testing.T) {
	t.Helper()
	c := f.intent.Candidate
	roles := f.createRole(t, "fixture_mongo_handoff", append(f.commonPrivileges(),
		mongoHandoffFixturePrivilege(c.JournalDatabase, myMongoFixtureJournal, "insert")))
	if err := f.admin.Client().Database(c.Stager.Database).RunCommand(t.Context(), bson.D{{Key: "updateUser", Value: c.Stager.User},
		{Key: "roles", Value: roles}, {Key: "writeConcern", Value: mongoHandoffFixtureMajority()}}).Err(); err != nil {
		t.Fatal("could not replace disposable staging grants with append-only decision grants")
	}
	if _, err := f.stage.Collection("execution_run_snapshots").InsertOne(t.Context(), bson.D{{Key: "_id", Value: "handoff-forbidden"}}); err == nil {
		t.Fatal("handoff account still has native data writer privileges")
	}
}

func (f mysqlMongoHandoffFixture) installRuntime(t *testing.T, writeCollections ...string) string {
	t.Helper()
	c := f.intent.Candidate
	privileges := f.commonPrivileges()
	for _, name := range append([]string{"execution_engine_instances", "execution_projects"}, writeCollections...) {
		privileges = append(privileges, mongoHandoffFixturePrivilege(c.Database, name, "insert", "update", "remove"))
	}
	roles := f.createRole(t, "fixture_mongo_guarded_runtime", privileges)
	password := rand.Text()
	if err := f.admin.Client().Database("admin").RunCommand(t.Context(), bson.D{{Key: "createUser", Value: mongoHandoffFixtureRuntime},
		{Key: "pwd", Value: password}, {Key: "roles", Value: roles}, {Key: "writeConcern", Value: mongoHandoffFixtureMajority()}}).Err(); err != nil {
		t.Fatal("could not create the disposable authorized runtime principal")
	}
	uri := strings.Replace(f.client.stager, "://"+c.Stager.User+":", "://"+mongoHandoffFixtureRuntime+":", 1)
	separator := strings.Index(uri, "://"+mongoHandoffFixtureRuntime+":")
	if separator < 0 {
		t.Fatal("fixture URI must contain the staging user")
	}
	secretStart := separator + len("://"+mongoHandoffFixtureRuntime+":")
	secretEnd := strings.IndexByte(uri[secretStart:], '@')
	if secretEnd < 0 {
		t.Fatal("fixture URI must contain staging credentials")
	}
	return uri[:secretStart] + password + uri[secretStart+secretEnd:]
}

func (f mysqlMongoHandoffFixture) worker(t *testing.T, ctx context.Context, generic, dedicated, candidateSHA, authorizationSHA, role string) *exec.Cmd {
	t.Helper()
	workdir := t.TempDir()
	if err := os.WriteFile(filepath.Join(workdir, ".env"), nil, 0600); err != nil {
		t.Fatal("could not isolate the native Worker environment")
	}
	cmd := exec.CommandContext(ctx, f.client.binary, "-db-driver=mongodb", "-role="+role, "-addr=127.0.0.1:0", "-workspaces="+t.TempDir())
	cmd.Dir = workdir
	cmd.Env = []string{"AGENTFLOW_SESSION_SECRET=" + rand.Text(), "AGENTFLOW_INSTANCE_ID=" + mongoHandoffFixtureInstance,
		"AGENTFLOW_CONTROL_TOKEN=" + rand.Text(),
		"AGENTFLOW_DRAIN_TIMEOUT=2s", "AGENTFLOW_SCHEDULER_ENABLED=false", "AGENTFLOW_API_URL=http://127.0.0.1:1",
		"MANTIS_EXECUTION_MONGODB_DATABASE=" + f.intent.Candidate.Database, "MANTIS_EXECUTION_MONGODB_URI=" + generic,
		mongoHandoffRuntimeURIEnv + "=" + dedicated, mongoRuntimeCandidateEnv + "=" + candidateSHA,
		mongoRuntimeAuthorizationEnv + "=" + authorizationSHA}
	if dedicated != "" {
		cmd.Env = append(cmd.Env, mongoRuntimeJournalEnv+"="+f.intent.Candidate.JournalDatabase)
	}
	return cmd
}

func (f mysqlMongoHandoffFixture) rejectWorker(t *testing.T, generic, dedicated, identity, authorization, role, want string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	body, err := f.worker(t, ctx, generic, dedicated, identity, authorization, role).CombinedOutput()
	checkMongoHandoffWorkerOutput(t, body, generic, dedicated)
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 1 || ctx.Err() != nil || !bytes.Contains(body, []byte(want)) {
		t.Fatalf("expected Worker refusal %q before a heartbeat: %v", want, err)
	}
	if count, err := f.admin.Collection("execution_engine_instances").CountDocuments(t.Context(), bson.D{}); err != nil || count != 0 {
		t.Fatal("refused Worker left a candidate heartbeat")
	}
}

func checkMongoHandoffWorkerOutput(t *testing.T, body []byte, credentials ...string) {
	t.Helper()
	var nonempty []string
	for _, credential := range credentials {
		if credential != "" {
			nonempty = append(nonempty, credential)
		}
	}
	redactor := reverseHandoffFixtureRedactor(nonempty)
	if redactor.Replace(string(body)) != string(body) {
		t.Fatal("the native Worker output exposed a fixture credential")
	}
}

func (f mysqlMongoHandoffFixture) runWorker(t *testing.T, uri, authorizationSHA string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 40*time.Second)
	defer cancel()
	cmd := f.worker(t, ctx, "", uri, f.intent.Candidate.IdentitySHA256, authorizationSHA, "worker")
	var body bytes.Buffer
	cmd.Stdout, cmd.Stderr = &body, &body
	if err := cmd.Start(); err != nil {
		t.Fatal("could not start the native MongoDB candidate Worker")
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	finished := false
	defer func() {
		if !finished {
			_ = cmd.Process.Kill()
			<-done
		}
		checkMongoHandoffWorkerOutput(t, body.Bytes(), uri)
	}()
	clock := time.NewTicker(50 * time.Millisecond)
	defer clock.Stop()
	instances := f.admin.Collection("execution_engine_instances")
	filter := bson.D{{Key: "_id", Value: mongoHandoffFixtureInstance}, {Key: "role", Value: "worker"},
		{Key: "$expr", Value: bson.D{{Key: "$gt", Value: bson.A{"$lease_until", "$$NOW"}}}}}
	for {
		err := instances.FindOne(ctx, filter).Err()
		if err == nil {
			break
		}
		if !errors.Is(err, mongo.ErrNoDocuments) {
			t.Fatal("could not independently inspect the native Worker heartbeat")
		}
		select {
		case err := <-done:
			finished = true
			redactor := reverseHandoffFixtureRedactor([]string{uri})
			t.Fatalf("native MongoDB candidate Worker exited before its heartbeat: %v %s", err, redactor.Replace(body.String()))
		case <-ctx.Done():
			t.Fatal("native MongoDB candidate Worker did not publish its heartbeat")
		case <-clock.C:
		}
	}
	runtime, _ := mongoMigrationFixtureClient(t, uri, f.intent.Candidate.Database)
	project := bson.D{{Key: "_id", Value: myMongoFixtureProject}}
	update := bson.D{{Key: "$set", Value: bson.D{{Key: "candidate_handoff_write", Value: true}}}}
	if result, err := runtime.Collection("execution_projects").UpdateOne(ctx, project, update); err != nil || result.ModifiedCount != 1 {
		t.Fatal("authorized runtime account could not commit an isolated candidate project write")
	}
	if err := f.admin.Collection("execution_projects").FindOne(ctx, append(project, bson.E{Key: "candidate_handoff_write", Value: true})).Err(); err != nil {
		t.Fatal("independent reader could not see the candidate runtime project write")
	}
	for _, collection := range []*mongo.Collection{runtime.Collection(mongoHandoffFixtureFence),
		runtime.Client().Database(f.intent.Candidate.JournalDatabase).Collection(myMongoFixtureJournal)} {
		if _, err := collection.UpdateOne(ctx, bson.D{}, update); err == nil {
			t.Fatal("authorized runtime account can edit the migration fence or journal")
		}
	}
	f.assertSourceFrozen(t)
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal("could not stop the native MongoDB candidate Worker")
	}
	err := <-done
	finished = true
	if err != nil {
		t.Fatalf("native MongoDB candidate Worker did not shut down cleanly: %v", err)
	}
}
