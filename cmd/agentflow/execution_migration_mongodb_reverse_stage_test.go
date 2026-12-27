// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"

	"agentflow/internal/executionstorage"
	executionmongo "agentflow/internal/runstore/mongodb"

	"go.mongodb.org/mongo-driver/v2/bson"
)

const mongoReverseCandidateFixtureJournal = "execution_mongodb_reverse_migration_batches"

func TestMySQLMongoReverseCandidateCLI(t *testing.T) {
	scenario := os.Getenv("MANTIS_EXECUTION_TEST_MYSQL_MONGODB_REVERSE_STAGE")
	if scenario == "" {
		t.Skip("requires fresh isolated original MySQL, authorized MongoDB, and MySQL candidate fixtures")
	}
	if scenario != "1" && scenario != "issue-dispatch" && scenario != "native-issue-dispatch" && scenario != "mr-original-delivery" {
		t.Fatal("set the reverse stage test to 1, issue-dispatch, native-issue-dispatch, or mr-original-delivery on fresh stores")
	}
	ledger, native := scenario != "1", scenario == "native-issue-dispatch"
	originalDelivery := scenario == "mr-original-delivery"
	candidateDSN := os.Getenv("MANTIS_EXECUTION_TEST_BATCH_MYSQL_REVERSE_CANDIDATE_DSN")
	if candidateDSN == "" {
		t.Fatal("missing the disposable isolated MySQL reverse candidate installer DSN")
	}
	forwardScenario := "authorize"
	if ledger {
		forwardScenario = "issue-dispatch"
	}
	if originalDelivery {
		forwardScenario = scenario
	}
	f := prepareMySQLMongoHandoffFixture(t, forwardScenario)
	if ledger {
		f.checkMongoOriginalIssueArchive(t)
	}
	f.narrowStager(t)
	if originalDelivery {
		setMongoOriginalDeliveryRepositoryName(t, f, "changed after independent stage")
		f.rejectDecision(t, string(executionmongo.AuthorizeMySQLMongoHandoff), f.client.source, "complete frozen original definition")
		f.assertDecisionCount(t, 0)
		setMongoOriginalDeliveryRepositoryName(t, f, mongoOriginalDeliveryFixtureName)
	}
	handoff, authorization, err := f.decision(t, string(executionmongo.AuthorizeMySQLMongoHandoff), f.client.source, f.intent)
	if err != nil {
		t.Fatal(err)
	}
	if originalDelivery {
		if len(handoff.OriginalDeliverySHA256) != 64 || len(handoff.NativeRepositoriesSHA256) != 64 {
			t.Fatal("normal authorization did not bind both immutable delivery images")
		}
		f.assertExactDecision(t, migrationMongoHandoffVerify, authorization)
	}
	fence := executionmongo.MySQLMongoReverseFenceIntent{Handoff: f.intent,
		AuthorizationSHA256: mongoReverseFixtureSHA(authorization), ReplicaSetID: mongoReverseFixtureReplicaSetID(t, f.admin)}
	f.configureReverseFenceRoles(t)
	var runtimeURI string
	if native {
		runtimeURI = f.installRuntime(t, "execution_issues", "execution_runners", "execution_runner_preferences",
			"execution_admission_gates", "execution_issue_dispatches")
	} else {
		runtimeURI = f.installRuntime(t)
	}
	f.grantReverseExportFixtureWriter(t)
	if originalDelivery {
		role := f.createRole(t, "fixture_original_repository_write", bson.A{
			mongoHandoffFixturePrivilege(f.intent.Candidate.Database, "execution_repositories", "update"),
		})
		account := f.intent.RuntimeAccount
		runtimeDB := f.admin.Client().Database(account.Database)
		changeRole := func(command string) {
			t.Helper()
			if err := runtimeDB.RunCommand(t.Context(), bson.D{{Key: command, Value: account.User},
				{Key: "roles", Value: role}, {Key: "writeConcern", Value: mongoHandoffFixtureMajority()}}).Err(); err != nil {
				t.Fatal("could not temporarily exercise the original repository runtime privilege gate")
			}
		}
		changeRole("grantRolesToUser")
		f.rejectWorker(t, "", runtimeURI, f.intent.Candidate.IdentitySHA256, fence.AuthorizationSHA256,
			"worker", "outside its dedicated scope")
		changeRole("revokeRolesFromUser")
	}
	f.runWorker(t, runtimeURI, fence.AuthorizationSHA256)
	runtime, _ := mongoMigrationFixtureClient(t, runtimeURI, f.intent.Candidate.Database)
	project := bson.D{{Key: "_id", Value: myMongoFixtureProject}}
	update := bson.D{{Key: "$set", Value: bson.D{{Key: "name", Value: mongoReverseProjectName}}},
		{Key: "$unset", Value: bson.D{{Key: "candidate_handoff_write", Value: ""}}}}
	if _, err := runtime.Collection("execution_projects").UpdateOne(t.Context(), project, update); err != nil {
		t.Fatal("configure source project through its authorized runtime account")
	}
	f.writeReverseExportFixtureHistory(t, runtime, "rows")
	var nativeProofs []nativeMongoIssueReverseProof
	if native {
		nativeProofs = f.publishMongoReverseNativeIssueDispatches(t, runtime, fence.AuthorizationSHA256)
	}
	f.dropReverseFixtureUser(t, f.intent.RuntimeAccount)
	if originalDelivery {
		setMongoOriginalDeliveryRepositoryName(t, f, "changed after writer authorization")
		f.rejectReverseFence(t, migrationMongoReverseFence, fence, "", f.client.source, "authorized repository BSON")
		f.assertReverseFenceCount(t, 0)
		setMongoOriginalDeliveryRepositoryName(t, f, mongoOriginalDeliveryFixtureName)
		changeSourceClock := func(clock string) {
			f.unfreezeSource(t)
			mysqlExecFixture(t, f.sourceAdmin, "UPDATE repositories SET created_at=? WHERE id=?", clock, mongoOriginalDeliveryFixtureRepository)
			mysqlExecFixture(t, f.sourceAdmin, "SET PERSIST super_read_only = ON")
		}
		changeSourceClock("2026-10-03 08:09:10.124")
		f.rejectReverseFence(t, migrationMongoReverseFence, fence, "", f.client.source, "coverage differs from the frozen original MySQL proof")
		f.assertReverseFenceCount(t, 0)
		changeSourceClock("2026-10-03 08:09:10.123")
	}
	sealed, err := f.reverseFence(t, migrationMongoReverseFence, fence, "", f.client.source)
	if err != nil {
		t.Fatalf("mongo_reverse_seal_refused=%s", mongoReverseSealRefusal(err))
	}
	f.dropReverseFixtureUser(t, f.intent.Candidate.Stager)
	fenceSHA := mongoReverseFixtureSHA(sealed)
	planRaw, err := f.reverseFence(t, migrationMongoReversePlan, fence, fenceSHA, f.client.source)
	var plan executionmongo.MongoMySQLReversePlan
	if err != nil || json.Unmarshal(planRaw, &plan) != nil || plan.SourceSHA256 == "" {
		t.Fatalf("certify the exact authorized MongoDB source rows: %v", err)
	}
	wantVersion := 1
	if native {
		wantVersion = 3
		if plan.Counts["issue_dispatch_attempts"] != 6 || plan.Counts["tasks"] != 3 || plan.Counts["runs"] != 5 ||
			plan.Counts["execution_mongodb_return_issue_evidence"] < 2 {
			t.Fatalf("reverse v3 plan omitted original or newly published native Issue history: %v", plan.Counts)
		}
	} else if ledger {
		wantVersion = 2
		if plan.Counts["issue_dispatch_attempts"] != 4 || plan.Counts["tasks"] != 2 || plan.Counts["runs"] != 3 {
			t.Fatalf("reverse plan omitted MongoDB-owned or original SQL history: %v", plan.Counts)
		}
	}
	if originalDelivery {
		wantVersion = executionstorage.MongoMySQLReverseOriginalDeliveryFormat
		if plan.Counts["repositories"] != 1 || plan.Counts["mr_delivery_states"] != 2 {
			t.Fatalf("inverse omitted original delivery: %+v", plan.Counts)
		}
	}
	if plan.Version != wantVersion {
		t.Fatalf("unexpected MongoDB reverse plan version %d", plan.Version)
	}
	var originalUUID string
	if err := f.sourceReader.QueryRowContext(t.Context(), "SELECT @@GLOBAL.server_uuid").Scan(&originalUUID); err != nil {
		t.Fatal("read original MySQL fixture UUID")
	}
	candidate := prepareMongoReverseCandidateFixture(t, candidateDSN, originalUUID)
	if native {
		f.prepareMongoReverseNativeIssueCandidate(t, candidate, candidateDSN)
	}
	if ledger {
		candidate.exec(t, "GRANT INSERT ON "+quoteReverseCandidateFixtureName(candidate.binding.Database)+
			".issue_dispatch_attempts TO 'reverse_e2e_writer'@'%'")
	}
	if originalDelivery {
		for _, relation := range []string{"repositories", "mr_delivery_states"} {
			candidate.exec(t, "GRANT INSERT ON "+quoteReverseCandidateFixtureName(candidate.binding.Database)+"."+relation+" TO 'reverse_e2e_writer'@'%'")
		}
	}
	intent := fence.MySQLReverseCandidateIntent(candidate.binding, fenceSHA, plan.SourceSHA256)
	if ledger {
		intent.Source.Format = wantVersion
	}
	candidate.exec(t, `INSERT INTO run_artifact_blobs (run_id, id, size, digest) VALUES ('foreign-root', 'foreign-blob', 0, '')`)
	f.rejectMongoReverseCandidate(t, candidate, fence, intent, migrationMongoReverseStage, true, "conflicting existing rows in run_artifact_blobs")
	candidate.exec(t, `DELETE FROM run_artifact_blobs WHERE run_id = 'foreign-root' AND id = 'foreign-blob'`)
	wrong := intent
	wrong.Source.SourceSHA256 = strings.Repeat("a", 64)
	f.rejectMongoReverseCandidate(t, candidate, fence, wrong, migrationMongoReverseStage, false, "exact source SHA-256")
	var evidenceTables []string
	if native {
		evidenceTables = []string{"execution_mongodb_return_issue_evidence"}
	}
	if originalDelivery {
		evidenceTables = []string{"repositories", "mr_delivery_states"}
	}
	assertEmptyMongoReverseCandidateFixture(t, candidate, evidenceTables...)
	f.assertMongoReverseLateFailureRollback(t, candidate, fence, intent)
	assertEmptyMongoReverseCandidateFixture(t, candidate, evidenceTables...)

	candidate.exec(t, `ALTER TABLE execution_mongodb_reverse_migration_batches ADD CONSTRAINT fixture_refuse_receipt
		CHECK (JSON_UNQUOTE(JSON_EXTRACT(receipt, '$.kind')) <> 'mongodb-mysql-reverse-stage')`)
	f.rejectMongoReverseCandidate(t, candidate, fence, intent, migrationMongoReverseStage, false, "operation failed (error 3819)")
	assertEmptyMongoReverseCandidateFixture(t, candidate, evidenceTables...)
	candidate.exec(t, `ALTER TABLE execution_mongodb_reverse_migration_batches DROP CHECK fixture_refuse_receipt`)
	staged, err := f.mongoReverseCandidate(t, candidate, fence, intent, migrationMongoReverseStage, false)
	var receipt executionstorage.MongoMySQLReverseCandidateReceipt
	if err != nil || json.Unmarshal(staged, &receipt) != nil || receipt.Kind != "mongodb-mysql-reverse-stage" ||
		receipt.Version != wantVersion || receipt.Counts["run_events"] < 4 || receipt.CompletedAt.IsZero() {
		t.Fatalf("isolated MySQL candidate did not commit its exact MongoDB reverse stage: %v", err)
	}
	if receipt.Source != intent.Source {
		t.Fatal("candidate stage did not bind the supplied MongoDB reverse intent")
	}
	if replay, err := f.mongoReverseCandidate(t, candidate, fence, intent, migrationMongoReverseStage, true); err != nil || !bytes.Equal(replay, staged) {
		t.Fatalf("exact stage replay required an original source or changed its receipt: %v", err)
	}
	wrong = intent
	wrong.Source.FenceSHA256 = strings.Repeat("b", 64)
	f.rejectMongoReverseCandidate(t, candidate, fence, wrong, migrationMongoReverseStage, true, "different immutable stage intent")
	f.assertSourceFrozen(t)

	candidate.exec(t, `ALTER USER 'reverse_e2e_writer'@'%' ACCOUNT LOCK`)
	candidate.exec(t, `ALTER USER 'reverse_e2e_reader'@'%' ACCOUNT UNLOCK`)
	if checked, err := f.mongoReverseCandidate(t, candidate, fence, intent, migrationMongoReverseVerify, true); err != nil || !bytes.Equal(checked, staged) {
		t.Fatalf("independent MySQL verification differed from the exact committed MongoDB receipt: %v", err)
	}
	assertMongoReverseCandidateRows(t, candidate)
	if native {
		assertMongoReverseNativeIssueDispatches(t, candidate, readReverseFixtureIssueDispatchHistory(t, f.sourceReader, ""), nativeProofs)
		proof := nativeProofs[0]
		const alterEvidence = `UPDATE execution_mongodb_return_issue_evidence SET payload = ? WHERE kind = 'receipt' AND record_id = ?`
		corrupted := append(slices.Clone(proof.receiptBSON), 0)
		if _, err := candidate.admin.ExecContext(t.Context(), alterEvidence, corrupted, proof.task.RunID); err != nil {
			t.Fatal(err)
		}
		f.rejectMongoReverseCandidate(t, candidate, fence, intent, migrationMongoReverseVerify, true, "content differs from the exact typed MongoDB manifest")
		if _, err := candidate.admin.ExecContext(t.Context(), alterEvidence, proof.receiptBSON, proof.task.RunID); err != nil {
			t.Fatal(err)
		}
	} else if ledger {
		original := readReverseFixtureIssueDispatchHistory(t, f.sourceReader, "")
		recovered := readReverseFixtureIssueDispatchHistory(t, candidate.admin, "")
		if len(original.attempts) != 4 || len(original.tasks) != 2 || !slices.Equal(original.attempts, recovered.attempts) ||
			!slices.Equal(original.tasks, recovered.tasks) {
			t.Fatal("candidate lost an original Task, Issue dispatch generation or exact timestamp")
		}
		candidate.exec(t, `UPDATE issue_dispatch_attempts SET finished_at = '2026-10-03T09:18:07.654912346Z' WHERE task_id = '`+mongoDispatchRecoveryTask+`'`)
		f.rejectMongoReverseCandidate(t, candidate, fence, intent, migrationMongoReverseVerify, true, "content differs from the exact typed MongoDB manifest")
		candidate.exec(t, `UPDATE issue_dispatch_attempts SET finished_at = '`+mongoDispatchFinishedAt+`' WHERE task_id = '`+mongoDispatchRecoveryTask+`'`)
	}
	if originalDelivery {
		assertMongoOriginalDeliveryFixtureRows(t, f.sourceReader, candidate.admin)
		candidate.exec(t, "UPDATE mr_delivery_states SET checked_at = merged_at WHERE mr_iid = 7")
		f.rejectMongoReverseCandidate(t, candidate, fence, intent, migrationMongoReverseVerify, true, "content differs from the exact typed MongoDB manifest")
		candidate.exec(t, "UPDATE mr_delivery_states SET checked_at = NULL WHERE mr_iid = 7")
	}
	candidate.exec(t, `UPDATE run_artifact_blob_chunks SET data = X'00F62A00' WHERE run_id = 'reverse-fixture-native-run' AND sequence = 0`)
	f.rejectMongoReverseCandidate(t, candidate, fence, intent, migrationMongoReverseVerify, true, "content differs from the exact typed MongoDB manifest")
	candidate.exec(t, `UPDATE run_artifact_blob_chunks SET data = X'00F72A00' WHERE run_id = 'reverse-fixture-native-run' AND sequence = 0`)
	candidate.exec(t, `UPDATE run_events SET payload = NULL WHERE run_id = '`+myMongoFixtureRun+`' AND seq = 2`)
	f.rejectMongoReverseCandidate(t, candidate, fence, intent, migrationMongoReverseVerify, true, "content differs from the exact typed MongoDB manifest")
	candidate.exec(t, `UPDATE run_events SET payload = CAST('null' AS JSON) WHERE run_id = '`+myMongoFixtureRun+`' AND seq = 2`)
	if checked, err := f.mongoReverseCandidate(t, candidate, fence, intent, migrationMongoReverseVerify, true); err != nil || !bytes.Equal(checked, staged) {
		t.Fatalf("candidate verification did not reproduce the exact receipt after fixture data was restored: %v", err)
	}
	verifier := openReverseCandidateFixture(t, candidate.readerDSN)
	defer verifier.Close()
	if err := executionstorage.CheckMySQLReverseRuntimeStartup(t.Context(), verifier, nil); err == nil || !strings.Contains(err.Error(), "fenced for offline staging") {
		t.Fatal("ordinary MySQL startup accepted a MongoDB reverse staging marker")
	}
	f.assertSourceFrozen(t)
	if err := verifier.Close(); err != nil {
		t.Fatal("close staging verifier before the optional guarded handoff")
	}
	if mode := os.Getenv("MANTIS_EXECUTION_TEST_MYSQL_MONGODB_REVERSE_HANDOFF_MODE"); mode != "" {
		f.testMongoMySQLReverseHandoff(t, candidate, fence, intent, staged, runtimeURI, mode)
	}
}

func (f mysqlMongoHandoffFixture) checkMongoOriginalIssueArchive(t *testing.T) {
	t.Helper()
	ctx := t.Context()
	id := bson.D{{Key: "_id.issue_archive", Value: mongoDispatchRecoveryIssue}}
	var archived struct {
		Data []byte `bson:"data"`
	}
	if err := f.journal.FindOne(ctx, id).Decode(&archived); err != nil || len(archived.Data) == 0 {
		t.Fatalf("forward stage did not retain the original Issue BSON: %v", err)
	}
	var changed bson.D
	if err := bson.Unmarshal(archived.Data, &changed); err != nil {
		t.Fatal(err)
	}
	different, err := bson.Marshal(append(changed, bson.E{Key: "fixture_change", Value: 1}))
	if err != nil {
		t.Fatal(err)
	}
	update := func(raw []byte) {
		t.Helper()
		if changed, err := f.journal.UpdateOne(ctx, id, bson.D{{Key: "$set", Value: bson.D{{Key: "data", Value: raw}}}}); err != nil || changed.ModifiedCount != 1 {
			t.Fatalf("update disposable archive comparison fixture: %v", err)
		}
	}
	update(different)
	if _, err := f.client.run(ctx, migrationMongoVerifyAction, f.intent.Stage, mongoMigrationInvalidFixtureSecret); err == nil ||
		!strings.Contains(err.Error(), "original Issue archive digest differs") {
		t.Fatalf("offline verification accepted byte-level drift in the original Issue archive: %v", err)
	}
	update(archived.Data)
	verified, err := f.client.run(ctx, migrationMongoVerifyAction, f.intent.Stage, mongoMigrationInvalidFixtureSecret)
	if err != nil || mongoReverseFixtureSHA(verified) != f.intent.VerifiedStageSHA256 {
		t.Fatalf("restored Issue archive did not reproduce the exact independently verified stage: %v", err)
	}
}

func prepareMongoReverseCandidateFixture(t *testing.T, dsn, originalUUID string) reverseCandidateFixture {
	t.Helper()
	candidate := prepareReverseCandidateFixture(t, dsn, originalUUID)
	database := quoteReverseCandidateFixtureName(candidate.binding.Database)
	candidate.exec(t, "REVOKE INSERT ON "+database+"."+reverseCandidateFixtureJournal+" FROM 'reverse_e2e_writer'@'%'")
	candidate.exec(t, "DROP TABLE "+reverseCandidateFixtureJournal)
	candidate.exec(t, `CREATE TABLE execution_mongodb_reverse_migration_batches (
		slot TINYINT UNSIGNED NOT NULL PRIMARY KEY CHECK (slot = 1), receipt JSON NOT NULL
	) ENGINE=InnoDB`)
	candidate.exec(t, "GRANT INSERT ON "+database+"."+mongoReverseCandidateFixtureJournal+" TO 'reverse_e2e_writer'@'%'")
	for _, account := range []string{"reverse_e2e_writer", "reverse_e2e_reader"} {
		candidate.exec(t, "GRANT SHOW DATABASES ON *.* TO '"+account+"'@'%'")
	}
	return candidate
}

func (f mysqlMongoHandoffFixture) assertMongoReverseLateFailureRollback(t *testing.T, candidate reverseCandidateFixture,
	fence executionmongo.MySQLMongoReverseFenceIntent, intent executionstorage.MongoMySQLReverseCandidateIntent,
) {
	t.Helper()
	awaitReverseCandidateFixtureClients(t, candidate.admin)
	writer := openReverseCandidateFixture(t, candidate.writerDSN)
	defer writer.Close()
	reader, _ := mongoMigrationFixtureClient(t, f.client.reader, f.intent.Candidate.Database)
	refusal := errors.New("fixture late source audit refusal")
	result, err := executionstorage.StageMongoMySQLReverseCandidate(t.Context(), writer, intent,
		func(ctx context.Context, consume func(executionstorage.MongoMySQLReverseCandidateInput, func(context.Context) error) error) error {
			return executionmongo.WithMongoMySQLReverseCandidateSource(ctx, reader, f.sourceReader, fence, intent.Source.FenceSHA256, intent.Source.SourceSHA256,
				func(input executionstorage.MongoMySQLReverseCandidateInput, recheck func(context.Context) error) error {
					return consume(input, func(ctx context.Context) error {
						if err := recheck(ctx); err != nil {
							return err
						}
						return refusal
					})
				})
		})
	if !errors.Is(err, refusal) || result.Kind != "" {
		t.Fatalf("late isolation failure escaped the atomic target rollback: %v", err)
	}
}

func (f mysqlMongoHandoffFixture) mongoReverseCandidate(t *testing.T, candidate reverseCandidateFixture, fence executionmongo.MySQLMongoReverseFenceIntent,
	intent executionstorage.MongoMySQLReverseCandidateIntent, action string, noSources bool,
) ([]byte, error) {
	t.Helper()
	return f.mongoReverseCandidateWithHandoff(t, candidate, fence, intent, action, noSources, nil, nil, nil)
}

func (f mysqlMongoHandoffFixture) mongoReverseCandidateWithHandoff(t *testing.T, candidate reverseCandidateFixture, fence executionmongo.MySQLMongoReverseFenceIntent,
	intent executionstorage.MongoMySQLReverseCandidateIntent, action string, noSources bool, extraEnv, extraFlags, extraSecrets []string,
) ([]byte, error) {
	t.Helper()
	awaitReverseCandidateFixtureClients(t, candidate.admin)
	ctx, cancel := context.WithTimeout(t.Context(), 55*time.Second)
	defer cancel()
	flags := mysqlMongoMigrationCLIArgs(migrationMongoHandoffVerify, fence.Handoff.Candidate, fence.Handoff.Stage)
	flags[0] = "-db-action=" + action
	flags = append(flags,
		"-"+mongoRuntimeAccountFlag+"="+mongoMigrationFixtureAccount(fence.Handoff.RuntimeAccount),
		"-"+mongoVerifiedStageFlag+"="+fence.Handoff.VerifiedStageSHA256,
		"-"+mongoReverseAuthorizationFlag+"="+fence.AuthorizationSHA256,
		"-"+mongoReverseReplicaSetFlag+"="+fence.ReplicaSetID,
		"-"+mongoReverseFenceProofFlag+"="+intent.Source.FenceSHA256,
		"-"+mongoReverseStageSourceFlag+"="+intent.Source.SourceSHA256,
		"-"+mongoReverseTargetUUIDFlag+"="+intent.Candidate.ServerUUID,
		"-"+mongoReverseTargetDBFlag+"="+intent.Candidate.Database,
		"-"+mongoReverseTargetWriterFlag+"="+intent.Candidate.WriterAccount,
		"-"+mongoReverseTargetReaderFlag+"="+intent.Candidate.ReaderAccount)
	source, mongoReader := f.client.source, f.client.reader
	if noSources {
		source, mongoReader = mongoMigrationInvalidFixtureSecret, mongoMigrationInvalidFixtureSecret
	}
	cmd := exec.CommandContext(ctx, f.client.binary, append(flags, extraFlags...)...)
	cmd.Dir = f.client.workdir
	cmd.Env = append([]string{"MANTIS_MONGODB_URI=", "MANTIS_MONGODB_DATABASE=", mongoMigrationSourceEnv + "=" + source,
		mongoMigrationReaderEnv + "=" + mongoReader, reverseMySQLWriterEnv + "=" + candidate.writerDSN, reverseMySQLReaderEnv + "=" + candidate.readerDSN}, extraEnv...)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	redactor := reverseHandoffFixtureRedactor(append([]string{f.client.source, f.client.reader, candidate.writerDSN, candidate.readerDSN}, extraSecrets...))
	if redactor.Replace(string(out)) != string(out) || redactor.Replace(stderr.String()) != stderr.String() {
		t.Fatal("MongoDB reverse candidate command printed a fixture credential")
	}
	if err != nil {
		if len(out) != 0 {
			t.Fatal("MongoDB reverse candidate command published a receipt on failure")
		}
		return nil, fmt.Errorf("MongoDB reverse candidate command failed: %w (%s)", err, strings.TrimSpace(stderr.String()))
	}
	if len(out) == 0 || out[len(out)-1] != '\n' || bytes.Count(out, []byte("\n")) != 1 || !json.Valid(out) {
		t.Fatal("MongoDB reverse candidate stdout requires one JSON receipt")
	}
	return out, nil
}

func (f mysqlMongoHandoffFixture) rejectMongoReverseCandidate(t *testing.T, candidate reverseCandidateFixture, fence executionmongo.MySQLMongoReverseFenceIntent,
	intent executionstorage.MongoMySQLReverseCandidateIntent, action string, noSources bool, want string,
) {
	t.Helper()
	if raw, err := f.mongoReverseCandidate(t, candidate, fence, intent, action, noSources); err == nil || !strings.Contains(err.Error(), want) || len(raw) != 0 {
		t.Fatalf("expected exact MongoDB reverse candidate refusal %q without a receipt: %v", want, err)
	}
}

func assertEmptyMongoReverseCandidateFixture(t *testing.T, candidate reverseCandidateFixture, extra ...string) {
	t.Helper()
	tables := append(slices.Clone(reverseCandidateFixtureRelations), mongoReverseCandidateFixtureJournal, "issue_dispatch_attempts")
	for _, table := range append(tables, extra...) {
		var size int
		if err := candidate.admin.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM "+quoteReverseCandidateFixtureName(table)).Scan(&size); err != nil || size != 0 {
			t.Fatalf("atomic MongoDB reverse failure wrote candidate relation %s", table)
		}
	}
}

func assertMongoReverseCandidateRows(t *testing.T, candidate reverseCandidateFixture) {
	t.Helper()
	var verified bool
	err := candidate.admin.QueryRowContext(t.Context(), `SELECT
		EXISTS (SELECT 1 FROM projects WHERE id = ? AND name = ?)
		AND EXISTS (SELECT 1 FROM runs WHERE id = ? AND status = 'succeeded' AND log_sequence = 7 AND telemetry_sequence = 9)
		AND EXISTS (SELECT 1 FROM run_dispatch_keys WHERE run_id = ? AND dispatch_key = 'native-runtime-key')
		AND EXISTS (SELECT 1 FROM run_events WHERE run_id = ? AND seq = 0 AND payload IS NULL)
		AND EXISTS (SELECT 1 FROM run_events WHERE run_id = ? AND seq = 2 AND payload IS NOT NULL AND JSON_TYPE(payload) = 'NULL')
		AND EXISTS (SELECT 1 FROM run_events WHERE run_id = ? AND seq = 6 AND event_id = 'original-approval')
		AND EXISTS (SELECT 1 FROM run_nodes WHERE run_id = ? AND JSON_EXTRACT(payload, '$.approval.userId') = ?)
		AND EXISTS (SELECT 1 FROM run_artifact_blob_chunks WHERE run_id = ? AND sequence = 0 AND data = X'00F72A00')`,
		myMongoFixtureProject, mongoReverseProjectName, mongoReverseNativeRun, mongoReverseNativeRun, myMongoFixtureRun, myMongoFixtureRun,
		myMongoFixtureRun, mongoReverseNativeRun, myMongoFixtureUser, mongoReverseNativeRun).Scan(&verified)
	if err != nil || !verified {
		t.Fatal("native candidate SQL did not preserve the project, typed nulls, event gaps, approval actor, cursors or artifact bytes")
	}
}
