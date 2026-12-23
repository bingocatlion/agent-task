// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/runstore"
	executionmongo "agentflow/internal/runstore/mongodb"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

const (
	myMongoFixtureProject  = "mysql-original-project"
	myMongoFixtureWorkflow = "mysql-original-workflow"
	myMongoFixtureRevision = "original-sql-revision-42"
	myMongoFixtureRun      = "original-sql-run-id"
	myMongoFixtureIssue    = "original-sql-issue"
	myMongoFixtureBlob     = "original-sql-blob"
	myMongoFixtureUser     = int64(9007199254741031)
	myMongoFixtureJournal  = "execution_mysql_migration_v1"
	myMongoFamilyExclusion = "MongoDB migration export v1 excludes unkeyed and nested runs"
)

func TestMySQLMongoProjectMigrationOffline(t *testing.T) {
	const fixturePrefix = "MANTIS_EXECUTION_TEST_MYSQL_MONGODB_"
	names := []string{"SOURCE_ADMIN_DSN", "SOURCE_READER_DSN", "MONGO_ADMIN_URI", "MONGO_STAGER_URI", "MONGO_READER_URI", "DATABASE", "JOURNAL_DATABASE"}
	config := make(map[string]string, len(names))
	for _, key := range names {
		if value := os.Getenv(fixturePrefix + key); value != "" {
			config[key] = value
		}
	}
	if len(config) == 0 {
		t.Skip("requires separate disposable MySQL and authenticated MongoDB replica-set fixtures")
	}
	if len(config) != len(names) || !strings.HasPrefix(config["DATABASE"], "mantis_test_") ||
		!strings.HasPrefix(config["JOURNAL_DATABASE"], "mantis_test_") || config["DATABASE"] == config["JOURNAL_DATABASE"] {
		t.Fatal("set all MySQL to MongoDB fixture settings and two distinct mantis_test_ MongoDB database names")
	}
	familyMode := os.Getenv(fixturePrefix+"SETTLED_FAMILIES") == "1"
	ctx := t.Context()
	source, reader := guardedBatchMySQL(t, config["SOURCE_ADMIN_DSN"]), guardedBatchMySQL(t, config["SOURCE_READER_DSN"])
	checkMySQLMongoSourceFixture(t, source, reader)
	admin, adminAccount := mongoMigrationFixtureClient(t, config["MONGO_ADMIN_URI"], config["DATABASE"])
	stager, stageAccount := mongoMigrationFixtureClient(t, config["MONGO_STAGER_URI"], config["DATABASE"])
	verifier, verifyAccount := mongoMigrationFixtureClient(t, config["MONGO_READER_URI"], config["DATABASE"])
	verifyMongoMigrationFixtureEmpty(t, admin)
	if err := (executionDatabase{driver: "mysql", mysql: config["SOURCE_ADMIN_DSN"]}).administer(ctx, "init", io.Discard); err != nil {
		t.Fatal(err)
	}
	if _, err := executionmongo.ApplyExecutionCatalog(ctx, admin, true); err != nil {
		t.Fatal(err)
	}
	journal := admin.Client().Database(config["JOURNAL_DATABASE"])
	// Deny only the final receipt insert. Original docs and typed proofs all
	// reach the transaction before this server-side failure.
	validator := bson.D{{Key: "kind", Value: bson.D{{Key: "$ne", Value: "mysql-mongodb-project-stage"}}}}
	if err := journal.RunCommand(ctx, bson.D{{Key: "create", Value: myMongoFixtureJournal},
		{Key: "validator", Value: validator}, {Key: "writeConcern", Value: bson.D{{Key: "w", Value: "majority"}}}}).Err(); err != nil {
		t.Fatal(err)
	}
	baseTarget := admin
	if familyMode {
		baseTarget = nil
	}
	body := seedMySQLMongoProjectFixture(t, source, baseTarget)
	if _, err := reader.ExecContext(ctx, "UPDATE projects SET owner_user_id = owner_user_id WHERE id = ?", myMongoFixtureProject); err == nil {
		t.Fatal("the MySQL migration source account can write before the freeze")
	}
	candidateID, err := executionmongo.IdentifyMySQLMongoCandidate(ctx, admin, journal.Name())
	if err != nil {
		t.Fatal(err)
	}
	candidate := executionmongo.MySQLMongoCandidate{Database: admin.Name(), JournalDatabase: journal.Name(), IdentitySHA256: candidateID,
		Administrator: adminAccount, Stager: stageAccount, Reader: verifyAccount}
	plan, err := executionstorage.PlanMySQLMongoProjectExport(ctx, reader, myMongoFixtureProject)
	if err != nil || plan.Counts.PresentDispatches != 1 || plan.Counts.SealedDispatches != 1 || plan.Counts.DeletedDispatches != 1 ||
		plan.Counts.WorkflowRevisions != 1 || plan.Counts.Events != 3 || plan.Counts.Logs != 1 || plan.Counts.Artifacts != 2 {
		t.Fatalf("unexpected MySQL export plan: %+v %v", plan, err)
	}
	intent := executionmongo.MySQLMongoProjectMigration{BatchID: "mysql-mongo-offline-test", ProjectID: plan.ProjectID,
		SourceIdentitySHA256: plan.SourceIdentitySHA256, SourceSHA256: plan.SourceSHA256, TargetIdentitySHA256: candidateID}
	if _, err := executionmongo.StageMySQLMongoProject(ctx, nil, stager, candidate, intent); err == nil ||
		!strings.Contains(err.Error(), "preinstalled execution runtime fence") {
		t.Fatalf("new stage without the execution marker did not fail closed: %v", err)
	}
	installMySQLMongoFixtureRuntimeFence(t, admin, candidate)
	cli := newMySQLMongoMigrationFixtureCLI(t, config, candidate)
	if cli != nil {
		cli.planAndIdentity(t, plan, intent)
	}
	stage := func(original *sql.DB, request executionmongo.MySQLMongoProjectMigration) (executionmongo.MySQLMongoProjectReceipt, error) {
		if cli != nil {
			sourceDSN := ""
			if original != nil {
				sourceDSN = cli.source
			}
			attempt, cancel := context.WithTimeout(ctx, 45*time.Second)
			defer cancel()
			return cli.receipt(attempt, migrationMongoStageAction, request, sourceDSN)
		}
		return executionmongo.StageMySQLMongoProject(ctx, original, stager, candidate, request)
	}
	verify := func(request executionmongo.MySQLMongoProjectMigration) (executionmongo.MySQLMongoProjectReceipt, error) {
		if cli != nil {
			attempt, cancel := context.WithTimeout(ctx, 45*time.Second)
			defer cancel()
			return cli.receipt(attempt, migrationMongoVerifyAction, request, mongoMigrationInvalidFixtureSecret)
		}
		return executionmongo.VerifyMySQLMongoProject(ctx, verifier, candidate, request)
	}
	reject := func(request executionmongo.MySQLMongoProjectMigration, message string) {
		t.Helper()
		out, err := stage(reader, request)
		if err == nil || !strings.Contains(err.Error(), message) || out.Kind != "" {
			t.Fatalf("expected %q without a staging receipt, got %+v %v", message, out, err)
		}
	}
	checkMySQLMongoFixtureRejectsOtherAuthDatabase(t, admin, stager, verifier, candidate, intent)
	if _, err := verify(intent); err == nil || !strings.Contains(err.Error(), "not committed") {
		t.Fatalf("independent verifier found an unstaged project: %v", err)
	}
	if cli != nil {
		if out, err := stage(nil, intent); err == nil || !strings.Contains(err.Error(), mongoMigrationSourceEnv) || out.Kind != "" {
			t.Fatalf("a new production CLI stage accepted missing source credentials: %v", err)
		}
		wrongCandidate := intent
		wrongCandidate.TargetIdentitySHA256 = strings.Repeat("0", 64)
		if out, err := stage(nil, wrongCandidate); err == nil || !strings.Contains(err.Error(), "candidate identity differs") || out.Kind != "" {
			t.Fatalf("the production CLI opened the source before selecting the exact MongoDB candidate: %v", err)
		}
	}
	if familyMode {
		seedMySQLMongoSettledFamilyFixture(t, source, reader, admin)
		testMySQLMongoSettledFamilyCLI(t, source, reader, admin, verifier, journal, cli, candidate)
		return
	}
	familyIntent := seedMySQLMongoSettledFamilyFixture(t, source, reader, nil)
	familyIntent.TargetIdentitySHA256 = candidateID
	reject(intent, "super_read_only")
	mysqlExecFixture(t, source, "SET PERSIST super_read_only = ON")
	t.Cleanup(func() {
		mysqlExecFixture(t, source, "RESET PERSIST IF EXISTS super_read_only")
		mysqlExecFixture(t, source, "SET GLOBAL super_read_only = OFF")
		mysqlExecFixture(t, source, "SET GLOBAL read_only = OFF")
	})
	var mysqlWriteDenied bool
	if _, err := source.ExecContext(ctx, "UPDATE projects SET owner_user_id = 2 WHERE id = ?", myMongoFixtureProject); err != nil {
		mysqlWriteDenied = true
	}
	if !mysqlWriteDenied {
		t.Fatal("original MySQL allowed writes after the persisted freeze")
	}

	executionCollections := []*mongo.Collection{admin.Collection("execution_run_snapshots"), admin.Collection("execution_run_entries"),
		admin.Collection("execution_dispatch_commands"), admin.Collection("execution_dispatch_keys"),
		admin.Collection("execution_run_artifact_blobs"), admin.Collection("execution_run_artifact_chunks"), journal.Collection(myMongoFixtureJournal)}
	requireEmpty := func(phase string) {
		t.Helper()
		for _, coll := range executionCollections {
			if count, err := coll.CountDocuments(ctx, bson.D{}); err != nil || count != 0 {
				t.Fatalf("%s leaked %d records in %s: %v", phase, count, coll.Name(), err)
			}
		}
	}
	reject(familyIntent, myMongoFamilyExclusion)
	if out, err := verify(familyIntent); err == nil || !strings.Contains(err.Error(), "not committed") || out.Kind != "" {
		t.Fatalf("independent verifier found a receipt for the unsupported family: %+v %v", out, err)
	}
	requireEmpty("settled family refusal")
	t.Log("mongo_forward_settled_family=refused_without_writes")

	badDigest := intent
	badDigest.SourceSHA256 = strings.Repeat("1", 64)
	reject(badDigest, "source digest changed")
	reject(intent, "candidate write failed")
	requireEmpty("final receipt failure")
	if err := journal.RunCommand(ctx, bson.D{{Key: "collMod", Value: myMongoFixtureJournal},
		{Key: "validator", Value: bson.D{}}, {Key: "writeConcern", Value: bson.D{{Key: "w", Value: "majority"}}}}).Err(); err != nil {
		t.Fatal(err)
	}

	type attempt struct {
		intent  executionmongo.MySQLMongoProjectMigration
		receipt executionmongo.MySQLMongoProjectReceipt
		err     error
	}
	competing := intent
	competing.BatchID += "-competing"
	ready := make(chan struct{})
	results := make(chan attempt, 2)
	for _, request := range []executionmongo.MySQLMongoProjectMigration{intent, competing} {
		go func() {
			<-ready
			receipt, err := stage(reader, request)
			results <- attempt{intent: request, receipt: receipt, err: err}
		}()
	}
	close(ready)
	first, second := <-results, <-results
	if first.err != nil {
		first, second = second, first
	}
	receipt, err := first.receipt, first.err
	intent = first.intent
	if err != nil || receipt.Kind != "mysql-mongodb-project-stage" || receipt.TargetWriteAuthorized || receipt.OriginalRunID != myMongoFixtureRun ||
		receipt.DispatchCount != 3 || receipt.SourceSHA256 != plan.SourceSHA256 {
		t.Fatalf("stage did not commit its original offline project: %+v %v", receipt, err)
	}
	if second.err == nil || !strings.Contains(second.err.Error(), "conflicts") || second.receipt.Kind != "" {
		t.Fatalf("competing candidate batch did not observe an immutable conflict: %+v %v", second.receipt, second.err)
	}
	if replay, err := stage(nil, intent); err != nil || replay != receipt {
		t.Fatalf("source-free exact replay differs: %+v %v", replay, err)
	}
	reject(second.intent, "conflicts")
	if verified, err := verify(intent); err != nil || verified != receipt {
		t.Fatalf("independent verifier differs: %+v %v", verified, err)
	}
	if _, err := verifier.Client().Database(journal.Name()).Collection(myMongoFixtureJournal).InsertOne(ctx,
		bson.D{{Key: "_id", Value: "verifier-must-not-write"}}); err == nil {
		t.Fatal("independent candidate verification login can write its journal")
	}
	cli.assertExactReplay(t, intent, receipt)
	// Legacy r2 stages have the same immutable proof and receipt, with no
	// execution-side marker. Simulate that topology only on this fixture.
	if err := admin.Collection(mongoHandoffFixtureFence).Drop(ctx); err != nil {
		t.Fatal("could not simulate the unmarked legacy MongoDB candidate")
	}
	if replay, err := stage(nil, intent); err != nil || replay != receipt {
		t.Fatalf("legacy candidate must still replay its exact stage without the source: %v", err)
	}
	if _, _, err := executionmongo.OpenExecutionStores(ctx, verifier, nil, executionmongo.MySQLMongoRuntimeIntent{
		JournalDatabase: candidate.JournalDatabase, CandidateIdentitySHA256: candidate.IdentitySHA256,
		AuthorizationSHA256: strings.Repeat("a", 64),
	}); err == nil || !strings.Contains(err.Error(), "preinstalled execution fence") {
		t.Fatalf("an unmarked legacy candidate must refuse requested runtime startup: %v", err)
	}
	installMySQLMongoFixtureRuntimeFence(t, admin, candidate)
	checkMySQLMongoFixtureNormalReads(t, verifier, body)
	checkMySQLMongoFixtureNullProof(t, journal.Collection(myMongoFixtureJournal))
	if result, err := admin.Collection("execution_run_artifact_chunks").UpdateOne(ctx,
		bson.D{{Key: "_id.sequence", Value: 1}}, bson.D{{Key: "$set", Value: bson.D{{Key: "data", Value: []byte{12, 0, 9}}}}}); err != nil ||
		result.ModifiedCount != 1 {
		t.Fatalf("change last chunk without changing length: %v", err)
	}
	if _, err := verify(intent); err == nil || !strings.Contains(err.Error(), "native candidate data differs") {
		t.Fatalf("independent verifier accepted changed binary bytes: %v", err)
	}
}

func checkMySQLMongoFixtureRejectsOtherAuthDatabase(t *testing.T, admin, stager, verifier *mongo.Database,
	candidate executionmongo.MySQLMongoCandidate, intent executionmongo.MySQLMongoProjectMigration,
) {
	t.Helper()
	const hiddenAuthDB = "mantis_test_other_migration_auth"
	const user = "undeclared-candidate-writer"
	if hiddenAuthDB == candidate.Database || hiddenAuthDB == candidate.JournalDatabase {
		t.Fatal("migration fixture requires a distinct auth database for its undeclared-account probe")
	}
	auth := admin.Client().Database(hiddenAuthDB)
	// Creating this account writes to the authentication catalog only. This
	// probe distinguishes the whole user inventory from the database list.
	if err := auth.RunCommand(t.Context(), bson.D{{Key: "createUser", Value: user}, {Key: "pwd", Value: rand.Text()},
		{Key: "roles", Value: bson.A{bson.D{{Key: "role", Value: "readWrite"}, {Key: "db", Value: candidate.Database}}}}}).Err(); err != nil {
		t.Fatal("could not install the undeclared MongoDB fixture account")
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
		defer cancel()
		if err := auth.RunCommand(cleanup, bson.D{{Key: "dropUser", Value: user}}).Err(); err != nil {
			t.Error("could not remove the undeclared MongoDB fixture account")
		}
	}()
	const want = "only the declared migration accounts"
	if receipt, err := executionmongo.StageMySQLMongoProject(t.Context(), nil, stager, candidate, intent); err == nil ||
		!strings.Contains(err.Error(), want) || receipt.Kind != "" {
		t.Fatalf("staging accepted an undeclared account from another auth database: %v", err)
	}
	if receipt, err := executionmongo.VerifyMySQLMongoProject(t.Context(), verifier, candidate, intent); err == nil ||
		!strings.Contains(err.Error(), want) || receipt.Kind != "" {
		t.Fatalf("verification accepted an undeclared account from another auth database: %v", err)
	}
}

func mongoMigrationFixtureClient(t *testing.T, uri, database string) (*mongo.Database, executionmongo.MongoMigrationAccount) {
	t.Helper()
	config, err := executionMongoOptions(uri, database)
	if err != nil || config.Auth == nil || config.Auth.Username == "" || config.Auth.AuthSource != "admin" || config.ReplicaSet == nil {
		t.Fatal("MongoDB fixture requires authenticated replica-set URIs with an explicit admin authSource")
	}
	for _, address := range config.Hosts {
		if !executionMongoLoopback(address) {
			t.Fatal("MongoDB migration fixture requires loopback seed members")
		}
	}
	client, err := mongo.Connect(config.SetDialer(&executionMongoLoopbackDialer{}))
	if err != nil {
		t.Fatal("could not connect clone fixture")
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := client.Disconnect(ctx); err != nil {
			t.Error("close MongoDB fixture client")
		}
	})
	return client.Database(database), executionmongo.MongoMigrationAccount{User: config.Auth.Username, Database: config.Auth.AuthSource}
}

func verifyMongoMigrationFixtureEmpty(t *testing.T, db *mongo.Database) {
	t.Helper()
	result, err := db.Client().ListDatabaseNames(t.Context(), bson.D{})
	if err != nil {
		t.Fatal("could not confirm disposable MongoDB fixture")
	}
	for _, name := range result {
		if name != "local" && name != "admin" && name != "config" {
			t.Fatal("MongoDB migration fixture must contain only system databases before installation")
		}
	}
}

func checkMySQLMongoSourceFixture(t *testing.T, admin, reader *sql.DB) {
	t.Helper()
	ctx := t.Context()
	var ad, au, ai, rd, ru, ri string
	if err := admin.QueryRowContext(ctx, "SELECT DATABASE(), CURRENT_USER(), @@server_uuid").Scan(&ad, &au, &ai); err != nil {
		t.Fatal(err)
	}
	if err := reader.QueryRowContext(ctx, "SELECT DATABASE(), CURRENT_USER(), @@server_uuid").Scan(&rd, &ru, &ri); err != nil {
		t.Fatal(err)
	}
	var databases, tables int
	var readOnly, persisted bool
	err := admin.QueryRowContext(ctx, `SELECT
		(SELECT COUNT(*) FROM information_schema.SCHEMATA WHERE SCHEMA_NAME NOT IN ('mysql','information_schema','performance_schema','sys') AND SCHEMA_NAME <> DATABASE()),
		(SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE()),
		@@GLOBAL.read_only OR @@GLOBAL.super_read_only,
		EXISTS(SELECT 1 FROM performance_schema.persisted_variables WHERE LOWER(VARIABLE_NAME) = 'super_read_only')`).
		Scan(&databases, &tables, &readOnly, &persisted)
	if err != nil || ad != rd || ai != ri || au == ru || databases != 0 || tables != 0 || readOnly || persisted {
		t.Fatal("MySQL migration fixture requires an empty isolated source and distinct staging reader")
	}
}

func mysqlExecFixture(t *testing.T, source *sql.DB, statement string, args ...any) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 10*time.Second)
	defer cancel()
	if _, err := source.ExecContext(ctx, statement, args...); err != nil {
		t.Fatal(err)
	}
}

func seedMySQLMongoProjectFixture(t *testing.T, source *sql.DB, target *mongo.Database) []byte {
	t.Helper()
	my := func(query string, args ...any) { t.Helper(); mysqlExecFixture(t, source, query, args...) }
	put := func(collection string, doc bson.D) {
		t.Helper()
		if _, err := target.Collection(collection).InsertOne(t.Context(), doc); err != nil {
			t.Fatal(err)
		}
	}
	const actor = "migration-member"
	const revisionDate = "2026-10-03 09:08:07.654"
	at := time.Date(2026, 10, 3, 9, 8, 7, 654000000, time.UTC)
	workflow := fmt.Sprintf(`{"id":%q,"projectId":%q,"version":1,"revision":1,"status":"published","nodes":[{"id":"review","type":"approval"}]}`,
		myMongoFixtureWorkflow, myMongoFixtureProject)
	head := strings.ReplaceAll(strings.ReplaceAll(workflow, `"version":1`, `"version":2`), `"revision":1`, `"revision":2`)
	project := fmt.Sprintf(`{"id":%q,"workflowId":%q}`, myMongoFixtureProject, myMongoFixtureWorkflow)
	revision := fmt.Sprintf(`{"id":%q,"kind":"workflow","entityId":%q,"version":1,"revision":1,"payload":%s}`,
		myMongoFixtureRevision, myMongoFixtureWorkflow, workflow)
	my("INSERT INTO users (id, login_name) VALUES (?, ?)", myMongoFixtureUser, actor)
	my("INSERT INTO projects (id, owner_user_id, payload) VALUES (?, ?, ?)", myMongoFixtureProject, myMongoFixtureUser, project)
	my("INSERT INTO project_members (project_id, user_id, role) VALUES (?, ?, 'member')", myMongoFixtureProject, myMongoFixtureUser)
	my("INSERT INTO projects (id, owner_user_id, payload) VALUES ('unrelated-sql-project', ?, '{\"id\":\"unrelated-sql-project\"}')", myMongoFixtureUser)
	my("INSERT INTO issues (id, project_id, payload) VALUES (?, ?, '{}')", myMongoFixtureIssue, myMongoFixtureProject)
	my("INSERT INTO workflows (id, version, revision, status, payload) VALUES (?, 2, 2, 'published', ?)", myMongoFixtureWorkflow, head)
	my("INSERT INTO definition_revisions (id, kind, entity_id, version, revision, payload, created_at) VALUES (?, 'workflow', ?, 1, 1, ?, ?)",
		myMongoFixtureRevision, myMongoFixtureWorkflow, revision, revisionDate)
	scope := fmt.Sprintf(`{"projectId":%q,"issueId":%q,"responsibleUserId":%d}`, myMongoFixtureProject, myMongoFixtureIssue, myMongoFixtureUser)
	my(`INSERT INTO runs (id, workflow_id, status, admission_state, revision, snapshot, execution_context, log_sequence, telemetry_sequence, created_at, updated_at)
		VALUES (?, ?, 'succeeded', 'released', 5, ?, ?, 31, 13, ?, ?)`, myMongoFixtureRun, myMongoFixtureWorkflow, workflow, scope, revisionDate, revisionDate)
	node := fmt.Sprintf(`{"nodeId":"review","status":"succeeded","attempt":2,"approval":{"userId":%d,"login":%q,"attempt":2,"reworkCount":1}}`, myMongoFixtureUser, actor)
	my("INSERT INTO run_nodes (run_id, node_id, status, attempt, payload) VALUES (?, 'review', 'succeeded', 2, ?)", myMongoFixtureRun, node)
	approval := fmt.Sprintf(`{"id":"original-approval","runId":%q,"nodeId":"review","type":"gate.approved","message":"approved","timestamp":"2026-10-03T09:08:07.654321Z"}`, myMongoFixtureRun)
	my(`INSERT INTO run_events (run_id, seq, event_id, node_id, type, message, payload, ts) VALUES
		(?, 0, 'sql-null-event', 'review', 'run.started', '', NULL, ?),
		(?, 2, 'json-null-event', 'review', 'run.observed', '', 'null', ?),
		(?, 6, 'original-approval', 'review', 'gate.approved', 'approved', ?, ?)`,
		myMongoFixtureRun, revisionDate, myMongoFixtureRun, revisionDate, myMongoFixtureRun, approval, revisionDate)
	my("INSERT INTO run_logs (run_id, seq, payload) VALUES (?, 3, ?)", myMongoFixtureRun,
		fmt.Sprintf(`{"id":"original-log","sequence":3,"body":"preserved log bytes","context":{"runId":%q,"nodeId":"review"}}`, myMongoFixtureRun))
	my("INSERT INTO run_telemetry (run_id, seq, payload) VALUES (?, 9, ?)", myMongoFixtureRun,
		fmt.Sprintf(`{"id":"original-telemetry","runId":%q,"sequence":9,"nodeId":"review","category":"verification","phase":"finish","name":"gate.approved","source":{"adapter":"runner"}}`, myMongoFixtureRun))
	my(`INSERT INTO run_artifacts (id, run_id, node_id, attempt, name, path, media_type, blob_id, content)
		VALUES ('inline', ?, 'review', 2, 'note', 'note.txt', 'text/plain', '', NULL)`, myMongoFixtureRun)
	first := bytes.Repeat([]byte{0x00, 0xf8, 0xff, 0x24}, runstore.ArtifactChunkBytes/4)
	last := []byte{0xfd, 0x00, 0xca}
	body := append(first, last...)
	digest := sha256.Sum256(body)
	sum := hex.EncodeToString(digest[:])
	my("INSERT INTO run_artifact_blobs (run_id, id, size, digest) VALUES (?, ?, ?, ?)", myMongoFixtureRun, myMongoFixtureBlob, len(body), sum)
	my("INSERT INTO run_artifact_blob_chunks (run_id, blob_id, sequence, data) VALUES (?, ?, 0, ?), (?, ?, 1, ?)",
		myMongoFixtureRun, myMongoFixtureBlob, first, myMongoFixtureRun, myMongoFixtureBlob, last)
	my(`INSERT INTO run_artifacts (id, run_id, node_id, attempt, name, path, media_type, size_bytes, sha256, blob_id, content)
		VALUES ('binary', ?, 'review', 2, 'binary', 'original.bin', 'application/octet-stream', ?, ?, ?, '')`, myMongoFixtureRun, len(body), sum, myMongoFixtureBlob)
	my(`INSERT INTO run_dispatch_keys (project_id, dispatch_key, fingerprint, run_id, created_at)
		VALUES (?, 'original-key', ?, ?, ?), (?, 'sealed-key', '', '', ?), (?, 'deleted-key', ?, 'deleted-original-id', ?)`,
		myMongoFixtureProject, strings.Repeat("e", 64), myMongoFixtureRun, revisionDate, myMongoFixtureProject, revisionDate,
		myMongoFixtureProject, strings.Repeat("d", 64), revisionDate)

	if target == nil {
		return body
	}
	put("execution_accounts", bson.D{{Key: "_id", Value: myMongoFixtureUser}, {Key: "canonical_login", Value: actor}, {Key: "login_name", Value: actor}})
	put("execution_projects", bson.D{{Key: "_id", Value: myMongoFixtureProject}, {Key: "owner_user_id", Value: myMongoFixtureUser},
		{Key: "member_count", Value: 1}, {Key: "members", Value: bson.A{bson.D{{Key: "user_id", Value: myMongoFixtureUser}, {Key: "role", Value: "member"}}}},
		{Key: "payload", Value: []byte(project)}})
	put("execution_issues", bson.D{{Key: "_id", Value: myMongoFixtureIssue}, {Key: "project_id", Value: myMongoFixtureProject},
		{Key: "number", Value: 1}, {Key: "payload", Value: []byte(fmt.Sprintf(`{"id":%q,"projectId":%q,"number":1}`, myMongoFixtureIssue, myMongoFixtureProject))}})
	put("execution_workflows", bson.D{{Key: "_id", Value: bson.D{{Key: "workflow_id", Value: myMongoFixtureWorkflow}, {Key: "generic", Value: false}}},
		{Key: "generation", Value: int64(1)}, {Key: "revision", Value: 2}, {Key: "payload", Value: []byte(head)}})
	put("execution_workflow_revisions", bson.D{{Key: "_id", Value: myMongoFixtureRevision}, {Key: "workflow_id", Value: myMongoFixtureWorkflow},
		{Key: "generic", Value: false}, {Key: "generation", Value: int64(1)}, {Key: "project_id", Value: myMongoFixtureProject},
		{Key: "version", Value: 1}, {Key: "revision", Value: 1}, {Key: "payload", Value: []byte(workflow)}, {Key: "created_at_ns", Value: at.UnixNano()}})
	return body
}

const (
	myMongoFamilyProject    = "mysql-family-project"
	myMongoFamilyRoot       = "mysql-family-original-root"
	myMongoFamilyChild      = "mysql-family-original-child"
	myMongoFamilyGrandchild = "mysql-family-original-grandchild"
	myMongoFamilyDetached   = "mysql-family-original-old-child"
	myMongoFamilyIssue      = "mysql-family-original-issue"
	myMongoFamilyRunner     = "mysql-family-runner"
	myMongoFamilyKey        = "family-original-key"
)

func seedMySQLMongoSettledFamilyFixture(t *testing.T, source, reader *sql.DB, target *mongo.Database) executionmongo.MySQLMongoProjectMigration {
	t.Helper()
	const (
		project    = myMongoFamilyProject
		root       = myMongoFamilyRoot
		child      = myMongoFamilyChild
		grandchild = myMongoFamilyGrandchild
		rootFlow   = "mysql-family-root-workflow"
		childFlow  = "mysql-family-child-workflow"
		leafFlow   = "mysql-family-leaf-workflow"
		runner     = myMongoFamilyRunner
		at         = "2026-10-03 09:08:07.654"
	)
	my := func(query string, args ...any) { t.Helper(); mysqlExecFixture(t, source, query, args...) }
	projectPayload := fmt.Sprintf(`{"id":%q,"workflowId":%q}`, project, rootFlow)
	my(`INSERT INTO projects (id, owner_user_id, payload) VALUES (?, ?, ?)`, project, myMongoFixtureUser, projectPayload)
	my("INSERT INTO runners (id) VALUES (?)", runner)
	for _, workflow := range []struct{ id, nodes string }{
		{rootFlow, fmt.Sprintf(`[{"id":"first","type":"sop","sopWorkflowId":%q}]`, childFlow)},
		{childFlow, fmt.Sprintf(`[{"id":"more","type":"sop","sopWorkflowId":%q}]`, leafFlow)},
		{leafFlow, `[{"id":"approve","type":"approval"}]`},
	} {
		payload := fmt.Sprintf(`{"id":%q,"projectId":%q,"status":"published","version":1,"revision":1,"nodes":%s}`,
			workflow.id, project, workflow.nodes)
		my("INSERT INTO workflows (id, version, revision, status, payload) VALUES (?, 1, 1, 'published', ?)", workflow.id, payload)
		if target != nil {
			insertMySQLMongoFamilyFixtureDoc(t, target, "execution_workflows",
				bson.D{{Key: "_id", Value: bson.D{{Key: "workflow_id", Value: workflow.id}, {Key: "generic", Value: false}}},
					{Key: "generation", Value: int64(1)}, {Key: "revision", Value: 1}, {Key: "payload", Value: []byte(payload)}})
		}
	}
	my(`INSERT INTO runs (id, workflow_id, status, admission_state, revision, snapshot, execution_context, workspace_cleaned_at, created_at, updated_at)
		SELECT ?, id, 'succeeded', 'released', 2, payload,
			JSON_OBJECT('projectId', ?, 'runId', ?, 'workflowId', id, 'workflowVersion', 1, 'traceId', ?,
				'responsibleUserId', CAST(? AS SIGNED), 'executionRunnerId', ?, 'runnerWorkspaceLayout', ?), ?, ?, ?
		FROM workflows WHERE id = ?`, root, project, root, root, myMongoFixtureUser, runner, domain.RunnerWorkspaceLayoutShared, at, at, at, rootFlow)
	my(`INSERT INTO runner_tasks (id, runner_id, status, payload)
		VALUES (?, ?, 'success', JSON_OBJECT('runId', ?, 'action', 'cleanup_run', 'workspace', ?))`,
		"rt-cleanup-"+root, runner, root, "runs/"+root)
	my(`INSERT INTO run_nodes (run_id, node_id, status, attempt, payload)
		VALUES (?, 'first', 'succeeded', 2, '{"nodeId":"first","status":"succeeded","attempt":2}')`, root)
	my(`INSERT INTO run_dispatch_keys (project_id, dispatch_key, fingerprint, run_id, created_at)
		VALUES (?, ?, ?, ?, ?)`, project, myMongoFamilyKey, strings.Repeat("a", 64), root, at)
	// Use a real same-project digest from before the children were added. The
	// older plan must not let a frozen stage bypass the new family evidence.
	plan, err := executionstorage.PlanMySQLMongoProjectExport(t.Context(), reader, project)
	if err != nil || plan.OriginalRunID != root || plan.Counts.PresentDispatches != 1 {
		t.Fatalf("could not plan the original keyed source before adding its settled children: %+v %v", plan, err)
	}

	for _, descendant := range []struct {
		id, workflow, parent, node string
		quotaParent                any
	}{
		{child, childFlow, root, "first", root},
		{grandchild, leafFlow, child, "more", nil},
		{myMongoFamilyDetached, childFlow, root, "first", nil},
	} {
		my(`INSERT INTO runs (id, workflow_id, status, admission_state, revision, quota_parent_run_id, snapshot, execution_context, created_at, updated_at)
			SELECT ?, id, 'succeeded', 'released', 2, ?, payload, JSON_OBJECT('projectId', ?, 'runId', ?, 'workflowId', id,
				'workflowVersion', 1, 'traceId', ?, 'responsibleUserId', CAST(? AS SIGNED), 'parentRunId', ?, 'parentNodeId', ?,
				'workspaceRunId', ?, 'executionRunnerId', ?, 'runnerWorkspaceLayout', ?), ?, ?
			FROM workflows WHERE id = ?`, descendant.id, descendant.quotaParent, project, descendant.id, root, myMongoFixtureUser,
			descendant.parent, descendant.node, root, runner, domain.RunnerWorkspaceLayoutShared, at, at, descendant.workflow)
	}
	my(`UPDATE run_nodes SET payload = JSON_SET(payload, '$.childRunId', ?) WHERE run_id = ? AND node_id = 'first'`, child, root)
	my(`INSERT INTO run_nodes (run_id, node_id, status, attempt, payload)
		VALUES (?, 'more', 'succeeded', 1, JSON_OBJECT('nodeId', 'more', 'status', 'succeeded', 'attempt', 1, 'childRunId', ?)),
			(?, 'approve', 'succeeded', 1, '{"nodeId":"approve","status":"succeeded","attempt":1}')`, child, grandchild, grandchild)
	my(`INSERT INTO runner_tasks (id, runner_id, status, payload)
		VALUES ('fixture-mysql-family-nested-work', ?, 'success', JSON_OBJECT('runId', ?, 'workspace', ?))`,
		runner, grandchild, "runs/"+root+"/workspace")
	my(`INSERT INTO run_artifacts (id, run_id, node_id, attempt, name, path, media_type, blob_id, content)
		VALUES ('family-original-artifact', ?, 'approve', 1, 'note', 'note.txt', 'text/plain', '', 'original family evidence')`, grandchild)
	my(`INSERT INTO run_logs (run_id, seq, payload) VALUES (?, 3,
		JSON_OBJECT('id', 'family-original-log', 'sequence', 3, 'body', 'nested run log', 'context', JSON_OBJECT('runId', ?)))`, grandchild, grandchild)
	my(`UPDATE runs SET log_sequence = 9 WHERE id = ?`, grandchild)
	my("INSERT INTO issues (id, project_id, payload) VALUES (?, ?, '{}')", myMongoFamilyIssue, project)
	my(`UPDATE runs SET execution_context = JSON_SET(JSON_REMOVE(execution_context, '$.projectId'), '$.issueId', ?)
		WHERE id = ?`, myMongoFamilyIssue, grandchild)

	if target != nil {
		insertMySQLMongoFamilyFixtureDoc(t, target, "execution_accounts",
			bson.D{{Key: "_id", Value: myMongoFixtureUser}, {Key: "canonical_login", Value: "migration-member"}, {Key: "login_name", Value: "migration-member"}})
		insertMySQLMongoFamilyFixtureDoc(t, target, "execution_projects",
			bson.D{{Key: "_id", Value: project}, {Key: "owner_user_id", Value: myMongoFixtureUser},
				{Key: "member_count", Value: 0}, {Key: "members", Value: bson.A{}}, {Key: "payload", Value: []byte(projectPayload)}})
		insertMySQLMongoFamilyFixtureDoc(t, target, "execution_issues",
			bson.D{{Key: "_id", Value: myMongoFamilyIssue}, {Key: "project_id", Value: project}, {Key: "number", Value: 1},
				{Key: "payload", Value: []byte(fmt.Sprintf(`{"id":%q,"projectId":%q,"number":1}`, myMongoFamilyIssue, project))}})
	}

	requirePlanRefusal := func(message string) {
		t.Helper()
		out, err := executionstorage.PlanMySQLMongoProjectExport(t.Context(), reader, project)
		if err == nil || !strings.Contains(err.Error(), message) || out != (executionstorage.MySQLMongoProjectExportPlan{}) {
			t.Fatalf("expected source family planning to refuse with %q: %+v %v", message, out, err)
		}
	}
	requirePlanRefusal(myMongoFamilyExclusion)
	my(`UPDATE run_nodes SET payload = JSON_SET(payload, '$.childRunId', 'missing-grandchild') WHERE run_id = ? AND node_id = 'more'`, child)
	requirePlanRefusal("current child reference disagrees with original parent, node, or project")
	my(`UPDATE run_nodes SET payload = JSON_SET(payload, '$.childRunId', ?) WHERE run_id = ? AND node_id = 'more'`, grandchild, child)
	my(`INSERT INTO run_nodes (run_id, node_id, status, attempt, payload)
		VALUES (?, 'foreign-loop', 'succeeded', 1, JSON_OBJECT('nodeId', 'foreign-loop', 'status', 'succeeded', 'attempt', 1, 'childRunId', ?))`,
		myMongoFixtureRun, grandchild)
	requirePlanRefusal("external or inexact inbound child reference")
	my(`DELETE FROM run_nodes WHERE run_id = ? AND node_id = 'foreign-loop'`, myMongoFixtureRun)
	requirePlanRefusal(myMongoFamilyExclusion)
	return executionmongo.MySQLMongoProjectMigration{BatchID: "mysql-mongo-settled-family", ProjectID: project,
		SourceIdentitySHA256: plan.SourceIdentitySHA256, SourceSHA256: plan.SourceSHA256}
}

func checkMySQLMongoFixtureNormalReads(t *testing.T, db *mongo.Database, artifact []byte) {
	t.Helper()
	ctx := t.Context()
	store, err := executionmongo.OpenRunsRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	fingerprint := strings.Repeat("e", 64)
	run, err := store.RunForDispatch(myMongoFixtureProject, "original-key", fingerprint)
	if err != nil || run.ID != myMongoFixtureRun || run.Status != "succeeded" || len(run.Events) != 3 ||
		run.Events[2].ID != "original-approval" || run.Events[2].Timestamp.Nanosecond() != 654321000 {
		t.Fatalf("normal read lost original Run or approval event: %v", err)
	}
	node := run.Nodes["review"]
	if node == nil || node.Approval == nil || node.Approval.UserID != myMongoFixtureUser || node.Approval.Attempt != 2 ||
		node.Approval.ReworkCount != 1 || run.ExecutionContext.ResponsibleUserID != myMongoFixtureUser {
		t.Fatal("normal read lost exact structured approval or actor")
	}
	for _, check := range []struct {
		key, fingerprint string
		want             error
	}{
		{"original-key", strings.Repeat("c", 64), runstore.ErrRunDispatchConflict},
		{"sealed-key", "", runstore.ErrRunDispatchSealed}, {"deleted-key", strings.Repeat("d", 64), runstore.ErrRunDispatchDeleted},
	} {
		if _, err := store.RunForDispatch(myMongoFixtureProject, check.key, check.fingerprint); !errors.Is(err, check.want) {
			t.Fatalf("normal dispatch did not preserve %s: %v", check.key, err)
		}
	}
	logs, err := store.QueryRunLogs(myMongoFixtureRun, "review", 0, 0, false, false, 20)
	if err != nil || logs.Sequence != 31 || len(logs.Logs) != 1 || logs.Logs[0].Sequence != 3 || logs.Logs[0].Body != "preserved log bytes" {
		t.Fatalf("normal log read lost original sequence or high-water mark: %v", err)
	}
	telemetry, err := store.QueryRunTelemetry(myMongoFixtureRun, "review", "runner", 0, 0, false, false, 20)
	if err != nil || telemetry.Sequence != 13 || len(telemetry.Events) != 1 || telemetry.Events[0].ID != "original-telemetry" {
		t.Fatalf("normal telemetry lost original sequence or high-water mark: %v", err)
	}
	meta, read, err := store.OpenArtifactContent(ctx, myMongoFixtureRun, "binary")
	if err != nil || meta.BlobID != myMongoFixtureBlob {
		t.Fatalf("normal artifact read lost its original blob address: %v", err)
	}
	defer read.Close()
	received, err := io.ReadAll(read)
	if err != nil || !bytes.Equal(received, artifact) {
		t.Fatalf("normal read lost artifact chunk bytes: %v", err)
	}
	projects, err := executionmongo.OpenProjectsRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	member, ok, err := projects.ProjectMembership(myMongoFixtureProject)
	if err != nil || !ok || member.OwnerID != myMongoFixtureUser || len(member.Members) != 1 || member.Members[0].Role != "member" {
		t.Fatalf("normal candidate project grants changed: %v", err)
	}
	if _, ok := projects.Project("unrelated-sql-project"); ok {
		t.Fatal("the source project outside the selected scope was imported")
	}
	workflows, err := executionmongo.OpenWorkflowsRepo(ctx, db, executionmongo.WorkflowLookups{})
	if err != nil {
		t.Fatal(err)
	}
	if revision, ok := workflows.WorkflowRevision(myMongoFixtureWorkflow, myMongoFixtureRevision); !ok || revision.Version != 1 || revision.Revision != 1 {
		t.Fatal("normal workflow read lost the original SQL revision version and ID")
	}
}

func checkMySQLMongoFixtureNullProof(t *testing.T, journal *mongo.Collection) {
	t.Helper()
	for _, test := range []struct {
		id       string
		original []byte
	}{
		{"sql-null-event", []byte(`,null,"2026-10-03T09:08:07.654Z"`)},
		{"json-null-event", []byte(`,"bnVsbA==","2026-10-03T09:08:07.654Z"`)},
	} {
		var actual struct {
			Data []byte `bson:"data"`
		}
		err := journal.FindOne(t.Context(), bson.D{{Key: "kind", Value: "event"}, {Key: "source_id", Value: test.id}}).Decode(&actual)
		if err != nil || !bytes.Contains(actual.Data, test.original) {
			t.Fatalf("candidate journal lost the exact %s payload distinction: %v", test.id, err)
		}
	}
}
