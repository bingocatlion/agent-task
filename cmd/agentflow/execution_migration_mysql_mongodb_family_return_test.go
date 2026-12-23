// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"agentflow/internal/executionstorage"
	"agentflow/internal/repo"
	executionmongo "agentflow/internal/runstore/mongodb"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

func prepareMySQLMongoOfflineFamilyOriginal(t *testing.T, source *sql.DB, intent executionmongo.MySQLMongoProjectMigration) {
	t.Helper()
	// The existing forward test's unrelated source was needed for its original
	// inbound-reference probe. The offline return accepts only one project.
	for _, table := range []string{"run_artifact_blob_chunks", "run_artifacts", "run_artifact_blobs", "run_logs", "run_telemetry", "run_events", "run_nodes"} {
		mysqlExecFixture(t, source, "DELETE FROM "+table+" WHERE run_id = ?", myMongoFixtureRun)
	}
	for _, row := range []struct {
		query string
		id    string
	}{
		{"DELETE FROM run_dispatch_keys WHERE project_id = ?", myMongoFixtureProject},
		{"DELETE FROM runs WHERE id = ?", myMongoFixtureRun},
		{"DELETE FROM issues WHERE id = ?", myMongoFixtureIssue},
		{"DELETE FROM definition_revisions WHERE id = ?", myMongoFixtureRevision},
		{"DELETE FROM workflows WHERE id = ?", myMongoFixtureWorkflow},
		{"DELETE FROM project_members WHERE project_id = ?", myMongoFixtureProject},
		{"DELETE FROM projects WHERE id = ?", myMongoFixtureProject},
		{"DELETE FROM projects WHERE id = ?", "unrelated-sql-project"},
	} {
		mysqlExecFixture(t, source, row.query, row.id)
	}
	mysqlExecFixture(t, source, `CREATE TABLE execution_mongodb_handoff_source_v1 (
		slot TINYINT UNSIGNED NOT NULL PRIMARY KEY CHECK (slot = 1), project_id VARCHAR(128) NOT NULL,
		batch_id VARCHAR(128) NOT NULL, source_identity_sha256 CHAR(64) NOT NULL,
		export_sha256 CHAR(64) NOT NULL, candidate_sha256 CHAR(64) NOT NULL) ENGINE=InnoDB`)
	mysqlExecFixture(t, source, `INSERT INTO execution_mongodb_handoff_source_v1
		(slot, project_id, batch_id, source_identity_sha256, export_sha256, candidate_sha256) VALUES (1, ?, ?, ?, ?, ?)`,
		intent.ProjectID, intent.BatchID, intent.SourceIdentitySHA256, intent.SourceSHA256, intent.TargetIdentitySHA256)
}

func testMySQLMongoOfflineFamilyReturn(t *testing.T, dsn string, source, sourceReader *sql.DB, admin, mongoReader *mongo.Database,
	cli *mysqlMongoMigrationFixtureCLI, candidate executionmongo.MySQLMongoCandidate, stage executionmongo.MySQLMongoProjectMigration, forward executionstorage.MySQLMongoProjectExportPlan,
	forwardReceipt []byte,
) {
	ctx := t.Context()
	testMySQLMongoFamilyHandoffPreflight(t, source, sourceReader, admin, cli, candidate, stage, forwardReceipt)
	native := os.Getenv("MANTIS_EXECUTION_TEST_MYSQL_MONGODB_NATIVE_FAMILY_RETURN") == "1"
	markPhase := func(phase string) {
		t.Helper()
		if native {
			t.Logf("mongo_native_family_return_phase=%s", phase)
		}
	}
	var nativeIDs []string
	var lineageSHA string
	if native {
		nativeIDs, lineageSHA = settleMySQLMongoNativeFamilyForReturn(t, admin, cli, stage, forwardReceipt)
	}
	var originalUUID string
	if err := source.QueryRowContext(ctx, "SELECT @@GLOBAL.server_uuid").Scan(&originalUUID); err != nil {
		t.Fatal("read the frozen original source UUID")
	}
	target := prepareMongoReverseCandidateFixture(t, dsn, originalUUID)
	target.exec(t, "GRANT INSERT ON "+quoteReverseCandidateFixtureName(target.binding.Database)+".runner_tasks TO 'reverse_e2e_writer'@'%'")
	if native {
		target.exec(t, executionstorage.MongoMySQLNativeFamilyAttemptsDDL)
		target.exec(t, "GRANT INSERT ON "+quoteReverseCandidateFixtureName(target.binding.Database)+"."+
			quoteReverseCandidateFixtureName(executionstorage.MongoMySQLNativeFamilyAttemptsTable)+" TO 'reverse_e2e_writer'@'%'")
	}
	original := executionmongo.MySQLMongoOfflineFamilyReturn{Stage: stage, Candidate: candidate,
		VerifiedStageSHA256: mongoReverseFixtureSHA(forwardReceipt), ReplicaSetID: mongoReverseFixtureReplicaSetID(t, admin),
		VerifiedNativeLineageSHA256: lineageSHA}
	roles := mysqlMongoHandoffFixture{admin: admin, intent: executionmongo.MySQLMongoHandoffIntent{Candidate: candidate}}
	roles.configureReverseFenceRoles(t)
	roles.grantMongoReverseWriteBlockInspector(t)
	plan := func() (executionmongo.MongoMySQLOfflineFamilyReturnPlan, error) {
		return executionmongo.PlanMySQLMongoOfflineFamilyReturn(ctx, mongoReader, sourceReader, original)
	}
	if _, err := plan(); err == nil || !strings.Contains(err.Error(), "removal of the fence stager") {
		t.Fatalf("offline return accepted a MongoDB writer: %v", err)
	}
	roles.dropReverseFixtureUser(t, candidate.Stager)
	if _, err := plan(); err == nil || !strings.Contains(err.Error(), "native majority global write block") {
		t.Fatalf("offline return accepted MongoDB without a durable write block: %v", err)
	}
	roles.enableMongoReverseFixtureWriteBlock(t)
	markPhase("frozen-plan")
	if native {
		wrong := original
		wrong.VerifiedNativeLineageSHA256 = strings.Repeat("0", 64)
		if _, err := executionmongo.PlanMySQLMongoOfflineFamilyReturn(ctx, mongoReader, sourceReader, wrong); err == nil ||
			!strings.Contains(err.Error(), "requires the exact independent lineage receipt") {
			t.Fatalf("native family return accepted a foreign lineage witness: %v", err)
		}
	}
	back, err := plan()
	wantIDs := []string{myMongoFamilyChild, myMongoFamilyGrandchild, myMongoFamilyDetached, myMongoFamilyRoot}
	wantVersion, wantDispatches, wantAttempts := executionstorage.MongoMySQLReverseOfflineFamilyFormat, 1, 0
	if native {
		wantVersion, wantDispatches, wantAttempts = executionstorage.MongoMySQLReverseNativeFamilyFormat, 2, 2
	}
	if err != nil || back.Version != wantVersion || !slices.Equal(back.OriginalRunIDs, wantIDs) || !slices.Equal(back.NativeRunIDs, nativeIDs) ||
		back.Counts["runs"] != len(wantIDs)+len(nativeIDs) || back.Counts["runner_tasks"] != 2 || back.Counts["run_dispatch_keys"] != wantDispatches ||
		back.Counts[executionstorage.MongoMySQLNativeFamilyAttemptsTable] != wantAttempts || back.Proof.AuthorizationSHA256 != "" {
		if native {
			t.Logf("mongo_native_family_return_plan_failure=%s", nativeFamilyReturnPlanFailure(err))
		}
		t.Fatalf("unexpected offline settled family return plan: %+v %v", back, err)
	}
	markPhase("typed-cli-plan")
	intent := original.MySQLCandidateIntent(target.binding, back.Proof.SourceSHA256)
	var cliPlan executionmongo.MongoMySQLOfflineFamilyReturnPlan
	planned, err := offlineFamilyReturnFixtureCLI(t, cli, original, target, migrationMongoReversePlan, "", false)
	if err != nil || json.Unmarshal(planned, &cliPlan) != nil || !reflect.DeepEqual(cliPlan, back) {
		t.Fatalf("production CLI did not publish the exact offline family return plan: %v", err)
	}
	stageRows := func(ctx context.Context, consume func(executionstorage.MongoMySQLReverseCandidateInput, func(context.Context) error) error) error {
		return executionmongo.WithMySQLMongoOfflineFamilyReturn(ctx, mongoReader, sourceReader, original, back.Proof.SourceSHA256, consume)
	}
	breakSource := func(ctx context.Context, consume func(executionstorage.MongoMySQLReverseCandidateInput, func(context.Context) error) error) error {
		return stageRows(ctx, func(input executionstorage.MongoMySQLReverseCandidateInput, check func(context.Context) error) error {
			return consume(input, func(ctx context.Context) error {
				if err := admin.Client().Database("admin").RunCommand(ctx, bson.D{{Key: "setUserWriteBlockMode", Value: 1},
					{Key: "global", Value: false}}).Err(); err != nil {
					return err
				}
				return check(ctx)
			})
		})
	}
	markPhase("late-source-rollback")
	awaitReverseCandidateFixtureClients(t, target.admin)
	writer := openReverseCandidateFixture(t, target.writerDSN)
	lateReceipt, stageErr := executionstorage.StageMongoMySQLReverseCandidate(ctx, writer, intent, breakSource)
	closeErr := writer.Close()
	if stageErr == nil || !strings.Contains(stageErr.Error(), "native majority global write block") || lateReceipt.Kind != "" {
		t.Fatalf("offline family return committed despite the final native write block being withdrawn: %+v %v", lateReceipt, stageErr)
	}
	if closeErr != nil {
		t.Fatal("could not close the rollback fixture writer before the CLI stage")
	}
	if native {
		assertEmptyMongoReverseCandidateFixture(t, target, "runner_tasks", executionstorage.MongoMySQLNativeFamilyAttemptsTable)
	} else {
		assertEmptyMongoReverseCandidateFixture(t, target, "runner_tasks")
	}
	roles.enableMongoReverseFixtureWriteBlock(t)
	markPhase("candidate-stage")
	var staged executionstorage.MongoMySQLReverseCandidateReceipt
	stagedJSON, err := offlineFamilyReturnFixtureCLI(t, cli, original, target, migrationMongoReverseStage, back.Proof.SourceSHA256, false)
	if err != nil || json.Unmarshal(stagedJSON, &staged) != nil ||
		staged.Kind != "mongodb-mysql-reverse-stage" || staged.Version != back.Version || staged.Source != back.Proof {
		t.Fatalf("offline family return failed to commit its exact typed scope: %+v %v", staged, err)
	}
	markPhase("source-free-replay")
	if replay, err := offlineFamilyReturnFixtureCLI(t, cli, original, target, migrationMongoReverseStage, back.Proof.SourceSHA256, true); err != nil || !bytes.Equal(replay, stagedJSON) {
		t.Fatalf("offline family return source-free replay differs: %v", err)
	}
	target.exec(t, `ALTER USER 'reverse_e2e_writer'@'%' ACCOUNT LOCK`)
	target.exec(t, `ALTER USER 'reverse_e2e_reader'@'%' ACCOUNT UNLOCK`)
	markPhase("independent-sql-readback")
	if verified, err := offlineFamilyReturnFixtureCLI(t, cli, original, target, migrationMongoReverseVerify, back.Proof.SourceSHA256, true); err != nil ||
		!bytes.Equal(verified, stagedJSON) {
		t.Fatalf("independent SQL verifier differs from the offline family stage: %v", err)
	}
	verifiedSHA := mongoReverseFixtureSHA(stagedJSON)
	var continuity repo.MySQLMongoNativeFamilyReadback
	if native {
		continuity = testMySQLNativeFamilyOrdinaryReadback(t, cli, original, target, back.Proof.SourceSHA256, verifiedSHA)
	}
	reader := openReverseCandidateFixture(t, target.readerDSN)
	defer reader.Close()
	if native {
		verifyMySQLMongoNativeFamilySQL(t, target.admin, reader, intent, nativeIDs, verifiedSHA)
	} else {
		returned, err := executionstorage.PlanMySQLMongoProjectExportWithHistory(ctx, reader, stage.ProjectID,
			executionstorage.MySQLMongoOfflineHistory{SettledFamilies: true})
		if err != nil || returned.SourceSHA256 != forward.SourceSHA256 || returned.Counts != forward.Counts {
			t.Fatalf("the isolated MySQL return changed the exact original family export: %+v %v", returned, err)
		}
	}
	var runnerRows, runtimeRows int
	var readback struct {
		Physical sql.NullString `json:"physical"`
		Parent   string         `json:"parent"`
	}
	var originalCell []byte
	if err := reader.QueryRowContext(ctx, `SELECT quota_parent_run_id, execution_context FROM runs WHERE id = ?`, myMongoFamilyGrandchild).
		Scan(&readback.Physical, &originalCell); err != nil {
		t.Fatal("read the restored original grandchild")
	}
	var scope map[string]json.RawMessage
	if err := json.Unmarshal(originalCell, &scope); err != nil || json.Unmarshal(scope["parentRunId"], &readback.Parent) != nil ||
		readback.Physical.Valid || readback.Parent != myMongoFamilyChild {
		t.Fatal("offline return lost the original SQL NULL versus JSON parent")
	}
	if err := reader.QueryRowContext(ctx, `SELECT (SELECT COUNT(*) FROM runners),
		(SELECT COUNT(*) FROM runner_tasks WHERE lease_owner IS NOT NULL AND lease_owner <> '' OR lease_until IS NOT NULL)`).
		Scan(&runnerRows, &runtimeRows); err != nil || runnerRows != 0 || runtimeRows != 0 {
		t.Fatal("offline return copied a live Runner registration or lease")
	}
	mysqlExecFixture(t, target.admin, `UPDATE runs SET quota_parent_run_id = '' WHERE id = ?`, myMongoFamilyGrandchild)
	if checked, err := executionstorage.VerifyMongoMySQLReverseCandidate(ctx, reader, intent); err == nil ||
		!strings.Contains(err.Error(), "content differs from the exact typed MongoDB manifest") || checked.Kind != "" {
		t.Fatalf("independent SQL verifier accepted changed physical parent evidence: %+v %v", checked, err)
	}
	t.Log("mongo_offline_settled_family_return=verified_and_replayed")
	if native {
		mysqlExecFixture(t, target.admin, `UPDATE runs SET quota_parent_run_id = NULL WHERE id = ?`, myMongoFamilyGrandchild)
		if restored, err := repo.VerifyMySQLMongoNativeFamilyReadback(ctx, reader, intent, verifiedSHA); err != nil || restored != continuity {
			t.Fatalf("could not restore the exact native family archive before SQL publication: %v", err)
		}
		if err := reader.Close(); err != nil {
			t.Fatal("could not close the candidate verifier before isolated SQL publication")
		}
		if os.Getenv("MANTIS_EXECUTION_TEST_MYSQL_MONGODB_NATIVE_FAMILY_HANDOFF") == "1" {
			testMySQLNativeFamilyHandoff(t, cli, original, target, dsn, mongoReader, back.Proof.SourceSHA256, verifiedSHA, continuity)
		} else {
			testMySQLNativeFamilyChildLifecycle(t, dsn, target, continuity)
		}
		t.Log("mongo_native_family_return=verified_and_replayed")
	}
}

func nativeFamilyReturnPlanFailure(err error) string {
	if err == nil {
		return "manifest"
	}
	message := err.Error()
	for _, outcome := range []struct{ text, code string }{
		{"exact independent lineage receipt", "lineage"},
		{"original native bytes differ", "lineage"},
		{"unsupported records in", "collection-scope"},
		{"foreign, nested, deletion-fenced", "run-scope"},
		{"unsettled admission, lease", "run-state"},
		{"inconsistent Run timestamps", "run-projection"},
		{"exact original workflow revision", "workflow-revision"},
		{"workspace-owning root", "workspace-cleanup"},
		{"detached or noncontiguous native event", "timeline"},
		{"native Run timeline projection", "timeline"},
		{"native node stream projection", "timeline"},
		{"exact MySQL DATETIME", "sql-time"},
		{"Runner without exact completed revocation", "runner-revocation"},
	} {
		if strings.Contains(message, outcome.text) {
			return outcome.code
		}
	}
	return "other"
}

func testMySQLMongoFamilyHandoffPreflight(t *testing.T, source, sourceReader *sql.DB, admin *mongo.Database,
	cli *mysqlMongoMigrationFixtureCLI, candidate executionmongo.MySQLMongoCandidate, stage executionmongo.MySQLMongoProjectMigration,
	forwardReceipt []byte,
) {
	var sourceAccount, sourceUUID string
	if err := sourceReader.QueryRowContext(t.Context(), "SELECT CURRENT_USER(), @@GLOBAL.server_uuid").Scan(&sourceAccount, &sourceUUID); err != nil {
		t.Fatal("could not identify the dedicated frozen MySQL source reader")
	}
	stageSHA := mongoReverseFixtureSHA(forwardReceipt)
	lineage, err := cli.run(t.Context(), migrationMongoVerifyAction, stage, mongoMigrationInvalidFixtureSecret,
		"-"+mongoVerifyFamilyLineageFlag, "-"+mongoVerifiedStageFlag+"="+stageSHA)
	if err != nil {
		t.Fatalf("independent verifier did not attest to the pristine v3 lineage: %v", err)
	}
	stager, _ := mongoMigrationFixtureClient(t, cli.stager, candidate.Database)
	handoff := executionmongo.MySQLMongoHandoffIntent{Stage: stage, Candidate: candidate, VerifiedStageSHA256: stageSHA,
		RuntimeAccount: executionmongo.MongoMigrationAccount{User: mongoHandoffFixtureRuntime, Database: "admin"}}
	intent := executionmongo.MySQLMongoFamilyHandoffPreflightIntent{Handoff: handoff, SourceReaderAccount: sourceAccount,
		VerifiedLineageSHA256: mongoReverseFixtureSHA(lineage)}
	fixture := mysqlMongoHandoffFixture{client: cli, admin: admin, stage: stager, intent: handoff,
		journal: admin.Client().Database(candidate.JournalDatabase).Collection(myMongoFixtureJournal)}
	preflight := func(client *mysqlMongoMigrationFixtureCLI, request executionmongo.MySQLMongoFamilyHandoffPreflightIntent) ([]byte, error) {
		ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
		defer cancel()
		return client.run(ctx, migrationMongoFamilyHandoffPreflight, request.Handoff.Stage, cli.source,
			"-"+mongoRuntimeAccountFlag+"="+mongoMigrationFixtureAccount(request.Handoff.RuntimeAccount),
			"-"+mongoVerifiedStageFlag+"="+request.Handoff.VerifiedStageSHA256,
			"-"+mongoFamilyHandoffSourceReaderFlag+"="+request.SourceReaderAccount,
			"-"+mongoFamilyHandoffLineageFlag+"="+request.VerifiedLineageSHA256)
	}
	reject := func(client *mysqlMongoMigrationFixtureCLI, request executionmongo.MySQLMongoFamilyHandoffPreflightIntent, reason string) {
		t.Helper()
		if raw, err := preflight(client, request); err == nil || len(raw) != 0 || !strings.Contains(err.Error(), reason) {
			t.Fatalf("expected v3 family handoff preflight to refuse with %q: %v", reason, err)
		}
		fixture.assertDecisionCount(t, 0)
	}
	reject(cli, intent, "privileges outside its dedicated scope")
	readOnlyRole := fixture.createRole(t, "fixture_mongo_family_readonly_stager", fixture.commonPrivileges())
	if err := admin.Client().Database(candidate.Stager.Database).RunCommand(t.Context(),
		bson.D{{Key: "updateUser", Value: candidate.Stager.User}, {Key: "roles", Value: readOnlyRole},
			{Key: "writeConcern", Value: mongoHandoffFixtureMajority()}}).Err(); err != nil {
		t.Fatal("could not remove the disposable stager's journal insert privilege")
	}
	reject(cli, intent, "dedicated append-only journal privilege")
	fixture.narrowStager(t)
	wrongWriter := *cli
	wrongWriter.stager = cli.reader
	reject(&wrongWriter, intent, "exact dedicated operation login")
	wrongReader := *cli
	wrongReader.reader = cli.stager
	reject(&wrongReader, intent, "exact dedicated operation login")
	wrongSource := intent
	wrongSource.SourceReaderAccount = "other-reader@%"
	reject(cli, wrongSource, "exact original MySQL source reader")
	badBinding := intent
	badBinding.Handoff.Stage.BatchID += "-other"
	reject(cli, badBinding, "source binding differs")
	badStage := intent
	badStage.Handoff.VerifiedStageSHA256 = strings.Repeat("0", 64)
	reject(cli, badStage, "differs from the exact verified v3 stage")
	badLineage := intent
	badLineage.VerifiedLineageSHA256 = strings.Repeat("0", 64)
	reject(cli, badLineage, "differs from the exact independent lineage receipt")
	mysqlExecFixture(t, source, "RESET PERSIST IF EXISTS super_read_only")
	reject(cli, intent, "requires persisted MySQL super_read_only")
	mysqlExecFixture(t, source, "SET PERSIST super_read_only = ON")

	gate := admin.Collection("execution_admission_gates")
	gateID := bson.D{{Key: "_id", Value: "fixture-unexpected-admission-gate"}}
	if _, err := gate.InsertOne(t.Context(), append(gateID, bson.E{Key: "version", Value: 1})); err != nil {
		t.Fatal("could not simulate unexpected candidate runtime data")
	}
	reject(cli, intent, "candidate contains data outside the one-project handoff")
	if result, err := gate.DeleteOne(t.Context(), gateID); err != nil || result.DeletedCount != 1 {
		t.Fatal("could not restore the isolated candidate before preflight")
	}
	raw, err := preflight(cli, intent)
	var receipt executionmongo.MySQLMongoFamilyHandoffPreflight
	if err != nil || json.Unmarshal(raw, &receipt) != nil || receipt.Kind != "mysql-mongodb-family-handoff-preflight" ||
		receipt.Version != 1 || receipt.RuntimeWriterAuthorized || receipt.Intent != intent || receipt.SourceServerUUID != sourceUUID ||
		len(receipt.SourceBaselineSHA256) != 64 || len(receipt.CandidateCatalogSHA256) != 64 {
		t.Fatalf("unexpected authenticated v3 family handoff preflight: %+v %v", receipt, err)
	}
	if replay, err := preflight(cli, intent); err != nil || !bytes.Equal(raw, replay) {
		t.Fatalf("authenticated v3 family handoff preflight changed on the exact same source and candidate: %v", err)
	}
	fixture.rejectDecision(t, string(executionmongo.AuthorizeMySQLMongoHandoff), cli.source, "settled family stage supports offline verification only")
	fixture.assertDecisionCount(t, 0)
	t.Log("mongo_family_handoff_preflight=verified_without_authorization")
}

func offlineFamilyReturnFixtureCLI(t *testing.T, cli *mysqlMongoMigrationFixtureCLI, original executionmongo.MySQLMongoOfflineFamilyReturn,
	target reverseCandidateFixture, action, planSHA string, noSources bool, extra ...string,
) ([]byte, error) {
	t.Helper()
	awaitReverseCandidateFixtureClients(t, target.admin)
	ctx, cancel := context.WithTimeout(t.Context(), 80*time.Second)
	defer cancel()
	args := mysqlMongoMigrationCLIArgs(migrationMongoHandoffVerify, original.Candidate, original.Stage)
	args[0] = "-db-action=" + action
	args = append(args, "-"+mongoOfflineFamilyReturnFlag, "-"+mongoVerifiedStageFlag+"="+original.VerifiedStageSHA256,
		"-"+mongoReverseReplicaSetFlag+"="+original.ReplicaSetID)
	if original.VerifiedNativeLineageSHA256 != "" {
		args = append(args, "-"+mongoFamilyHandoffLineageFlag+"="+original.VerifiedNativeLineageSHA256)
	}
	if action != migrationMongoReversePlan {
		args = append(args, "-"+mongoReverseStageSourceFlag+"="+planSHA,
			"-"+mongoReverseTargetUUIDFlag+"="+target.binding.ServerUUID, "-"+mongoReverseTargetDBFlag+"="+target.binding.Database,
			"-"+mongoReverseTargetWriterFlag+"="+target.binding.WriterAccount, "-"+mongoReverseTargetReaderFlag+"="+target.binding.ReaderAccount)
	}
	args = append(args, extra...)
	source, mongoReader := cli.source, cli.reader
	if noSources {
		source, mongoReader = mongoMigrationInvalidFixtureSecret, mongoMigrationInvalidFixtureSecret
	}
	cmd := exec.CommandContext(ctx, cli.binary, args...)
	cmd.Dir = cli.workdir
	cmd.Env = []string{mongoMigrationSourceEnv + "=" + source, mongoMigrationReaderEnv + "=" + mongoReader,
		reverseMySQLWriterEnv + "=" + target.writerDSN, reverseMySQLReaderEnv + "=" + target.readerDSN,
		reverseMySQLHandoffEnv + "=" + target.handoffDSN}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	credentials := []string{cli.source, cli.reader, target.writerDSN, target.readerDSN}
	if target.handoffDSN != "" {
		credentials = append(credentials, target.handoffDSN)
	}
	redactor := reverseHandoffFixtureRedactor(credentials)
	if redactor.Replace(string(out)) != string(out) || redactor.Replace(stderr.String()) != stderr.String() {
		return nil, errors.New("offline family return CLI printed a fixture credential")
	}
	if err != nil {
		return nil, fmt.Errorf("offline family return CLI failed: %w (%s)", err, strings.TrimSpace(stderr.String()))
	}
	if !json.Valid(out) || len(out) == 0 || out[len(out)-1] != '\n' || bytes.Count(out, []byte("\n")) != 1 {
		return nil, errors.New("offline family return CLI requires a single JSON receipt")
	}
	return out, nil
}
