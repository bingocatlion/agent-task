// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/url"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	executionmongo "agentflow/internal/runstore/mongodb"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

func TestMySQLMongoReverseSourceFenceCLI(t *testing.T) {
	mode := os.Getenv("MANTIS_EXECUTION_TEST_MYSQL_MONGODB_REVERSE_FENCE")
	if mode != "1" && mode != "history-v2" {
		t.Skip("requires a fresh authenticated reverse source fence fixture")
	}
	scenario := "authorize"
	if mode == "history-v2" {
		scenario = mode
	}
	f := prepareMySQLMongoHandoffFixture(t, scenario)
	f.narrowStager(t)
	_, authorization, err := f.decision(t, string(executionmongo.AuthorizeMySQLMongoHandoff), f.client.source, f.intent)
	if err != nil {
		t.Fatal(err)
	}
	intent := executionmongo.MySQLMongoReverseFenceIntent{Handoff: f.intent,
		AuthorizationSHA256: mongoReverseFixtureSHA(authorization), ReplicaSetID: mongoReverseFixtureReplicaSetID(t, f.admin)}
	f.rejectReverseFence(t, migrationMongoReverseFence, intent, "", f.client.source, "outside its dedicated scope")
	f.configureReverseFenceRoles(t)
	runtimeURI := f.installRuntime(t)
	f.rejectReverseFence(t, migrationMongoReverseFence, intent, "", f.client.source, "removal of the authorized runtime account")
	f.runWorker(t, runtimeURI, intent.AuthorizationSHA256)
	runtime, _ := mongoMigrationFixtureClient(t, runtimeURI, f.intent.Candidate.Database)
	projectFilter := bson.D{{Key: "_id", Value: myMongoFixtureProject}}
	nameUpdate := bson.D{{Key: "$set", Value: bson.D{{Key: "name", Value: "runtime wrote this isolated project"}}}}
	if written, err := runtime.Collection("execution_projects").UpdateOne(t.Context(), projectFilter, nameUpdate); err != nil || written.ModifiedCount != 1 {
		t.Fatal("the authorized runtime did not change the native project name")
	}
	f.dropReverseFixtureUser(t, f.intent.RuntimeAccount)
	if _, err := runtime.Collection("execution_projects").UpdateOne(t.Context(), projectFilter, nameUpdate); err == nil {
		t.Fatal("the formerly authorized connected runtime could still issue a project write")
	}
	f.assertSourceFrozen(t)

	other := intent
	other.ReplicaSetID = bson.NewObjectID().Hex()
	f.rejectReverseFence(t, migrationMongoReverseFence, other, "", f.client.source, "exact replica-set ID")
	other = intent
	other.AuthorizationSHA256 = strings.Repeat("a", 64)
	f.rejectReverseFence(t, migrationMongoReverseFence, other, "", f.client.source, "exact authorized handoff receipt")
	f.rejectReverseFence(t, migrationMongoReverseFence, intent, "", mongoMigrationInvalidFixtureSecret, "could not connect to the original MySQL")
	f.assertReverseFenceRejectsLiveData(t, intent)
	f.assertReverseFenceRejectsScope(t, intent)
	f.assertReverseFenceRejectsOpenTransaction(t, intent)
	f.assertReverseFenceCount(t, 0)

	sealed, err := f.reverseFence(t, migrationMongoReverseFence, intent, "", f.client.source)
	if err != nil {
		t.Fatal(err)
	}
	var receipt executionmongo.MySQLMongoReverseFenceReceipt
	if err := json.Unmarshal(sealed, &receipt); err != nil || receipt.Kind != "mongodb-mysql-reverse-source-fence" ||
		receipt.Version != 1 || receipt.Intent != intent || len(receipt.SnapshotSHA256) != 64 ||
		receipt.Documents == 0 || receipt.Collections == 0 || receipt.SealedAt.IsZero() {
		t.Fatal("reverse source fence receipt did not bind the authorized candidate snapshot")
	}
	if bytes.Contains(sealed, []byte("runtime wrote this isolated project")) {
		t.Fatal("reverse source fence receipt exposed runtime project data")
	}
	if replay, err := f.reverseFence(t, migrationMongoReverseFence, intent, "", f.client.source); err != nil || !bytes.Equal(replay, sealed) {
		t.Fatalf("exact reverse fence seal replay changed its receipt: %v", err)
	}
	f.assertReverseFenceCount(t, 1)
	fenceSHA := mongoReverseFixtureSHA(sealed)
	f.rejectReverseFence(t, migrationMongoReverseFenceVerify, intent, fenceSHA, f.client.source, "removal of the fence stager")
	f.dropReverseFixtureUser(t, f.intent.Candidate.Stager)
	f.rejectReverseFence(t, migrationMongoReverseFenceVerify, intent, strings.Repeat("b", 64), f.client.source, "supplied SHA-256")
	f.assertReverseFenceReplay(t, intent, fenceSHA, sealed)

	f.setArtifact(t, []byte{12, 0, 9})
	f.rejectReverseFence(t, migrationMongoReverseFenceVerify, intent, fenceSHA, f.client.source, "snapshot or exact fence intent changed")
	f.setArtifact(t, []byte{0xfd, 0x00, 0xca})
	f.assertReverseFenceReplay(t, intent, fenceSHA, sealed)

	f.restoreReverseFixtureRuntime(t, runtimeURI)
	f.rejectReverseFence(t, migrationMongoReverseFenceVerify, intent, fenceSHA, f.client.source, "removal of the authorized runtime account")
	f.rejectWorker(t, "", runtimeURI, f.intent.Candidate.IdentitySHA256, intent.AuthorizationSHA256, "worker", "closed by its reverse source fence")
	f.dropReverseFixtureUser(t, f.intent.RuntimeAccount)
	f.assertReverseFenceReplay(t, intent, fenceSHA, sealed)
	f.assertReverseFenceCount(t, 1)
	f.assertSourceFrozen(t)
}

func mongoReverseFixtureSHA(body []byte) string {
	digest := sha256.Sum256(body)
	return hex.EncodeToString(digest[:])
}

func mongoReverseFixtureReplicaSetID(t *testing.T, db *mongo.Database) string {
	t.Helper()
	var config bson.Raw
	if err := db.Client().Database("admin").RunCommand(t.Context(), bson.D{{Key: "replSetGetConfig", Value: 1}}).Decode(&config); err != nil {
		t.Fatal("could not read the disposable MongoDB replica-set ID")
	}
	id, ok := config.Lookup("config", "settings", "replicaSetId").ObjectIDOK()
	if !ok || id.IsZero() {
		t.Fatal("disposable MongoDB replica-set ID was missing")
	}
	return id.Hex()
}

func (f mysqlMongoHandoffFixture) configureReverseFenceRoles(t *testing.T) {
	t.Helper()
	c := f.intent.Candidate
	cluster := bson.D{{Key: "resource", Value: bson.D{{Key: "cluster", Value: true}}},
		{Key: "actions", Value: []string{"getCmdLineOpts", "listDatabases", "viewUser", "inprog", "replSetGetConfig"}}}
	common := f.commonPrivileges()
	common[len(common)-1] = cluster
	reader := f.createRole(t, "fixture_mongo_reverse_reader", common)
	stager := f.createRole(t, "fixture_mongo_reverse_fence", append(common,
		mongoHandoffFixturePrivilege(c.Database, mongoHandoffFixtureFence, "insert"),
		mongoHandoffFixturePrivilege(c.Reader.Database, "", "viewUser")))
	for _, account := range []struct {
		name  executionmongo.MongoMigrationAccount
		roles bson.A
	}{{c.Stager, stager}, {c.Reader, reader}} {
		if err := f.admin.Client().Database(account.name.Database).RunCommand(t.Context(), bson.D{
			{Key: "updateUser", Value: account.name.User}, {Key: "roles", Value: account.roles},
			{Key: "writeConcern", Value: mongoHandoffFixtureMajority()},
		}).Err(); err != nil {
			t.Fatal("could not install the disposable MongoDB reverse source grants")
		}
	}
}

func (f mysqlMongoHandoffFixture) dropReverseFixtureUser(t *testing.T, account executionmongo.MongoMigrationAccount) {
	t.Helper()
	if err := f.admin.Client().Database(account.Database).RunCommand(t.Context(), bson.D{{Key: "dropUser", Value: account.User},
		{Key: "writeConcern", Value: mongoHandoffFixtureMajority()}}).Err(); err != nil {
		t.Fatal("could not durably drop the disposable MongoDB writer")
	}
}

func (f mysqlMongoHandoffFixture) restoreReverseFixtureRuntime(t *testing.T, uri string) {
	t.Helper()
	parsed, err := url.Parse(uri)
	if err != nil || parsed.User == nil {
		t.Fatal("could not read disposable runtime fixture credentials")
	}
	password, ok := parsed.User.Password()
	if !ok {
		t.Fatal("disposable runtime password was missing")
	}
	account := f.intent.RuntimeAccount
	if err := f.admin.Client().Database(account.Database).RunCommand(t.Context(), bson.D{
		{Key: "createUser", Value: account.User}, {Key: "pwd", Value: password},
		{Key: "roles", Value: bson.A{bson.D{{Key: "role", Value: "fixture_mongo_guarded_runtime"}, {Key: "db", Value: "admin"}}}},
		{Key: "writeConcern", Value: mongoHandoffFixtureMajority()},
	}).Err(); err != nil {
		t.Fatal("could not recreate the disposable runtime credential to test stale authorization")
	}
}

func (f mysqlMongoHandoffFixture) reverseFence(t *testing.T, action string, intent executionmongo.MySQLMongoReverseFenceIntent,
	fenceSHA, source string,
) ([]byte, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Second)
	defer cancel()
	flags := mysqlMongoMigrationCLIArgs(migrationMongoHandoffVerify, intent.Handoff.Candidate, intent.Handoff.Stage)
	flags[0] = "-db-action=" + action
	flags = append(flags,
		"-"+mongoRuntimeAccountFlag+"="+mongoMigrationFixtureAccount(intent.Handoff.RuntimeAccount),
		"-"+mongoVerifiedStageFlag+"="+intent.Handoff.VerifiedStageSHA256,
		"-"+mongoReverseAuthorizationFlag+"="+intent.AuthorizationSHA256,
		"-"+mongoReverseReplicaSetFlag+"="+intent.ReplicaSetID)
	if fenceSHA != "" {
		flags = append(flags, "-"+mongoReverseFenceProofFlag+"="+fenceSHA)
	}
	cmd := exec.CommandContext(ctx, f.client.binary, flags...)
	cmd.Dir = f.client.workdir
	cmd.Env = []string{"MANTIS_MONGODB_URI=", "MANTIS_MONGODB_DATABASE=", mongoMigrationSourceEnv + "=" + source,
		mongoMigrationFenceEnv + "=" + f.client.stager, mongoMigrationReaderEnv + "=" + f.client.reader}
	return f.client.output(cmd)
}

// mongoReverseSealRefusal exposes a fixed category without publishing CLI output.
func mongoReverseSealRefusal(err error) string {
	for _, failure := range []struct{ message, code string }{
		{"all applied account and source changes to be majority committed", "majority"},
		{"exact replica-set ID", "primary"},
		{"could not pin the replica-set primary", "primary"},
		{"primary changed during", "primary"},
		{"active writes and open transactions", "drain"},
		{"undrained transaction", "drain"},
		{"no live API or Worker", "runtime"},
		{"authorized runtime account", "account"},
		{"declared offline principals", "account"},
		{"dedicated operation login", "account"},
		{"verifier account privileges", "account"},
		{"privileges outside", "account"},
		{"execution catalog", "catalog"},
		{"execution collection", "catalog"},
		{"TTL index", "catalog"},
		{"TTL-managed records", "catalog"},
		{"global read lock", "mysql_fence"},
		{"super_read_only", "mysql_fence"},
		{"frozen original MySQL proof", "source_proof"},
		{"original frozen MySQL source", "source_proof"},
		{"authorized repository BSON", "source_proof"},
		{"exact authorized handoff receipt", "handoff"},
		{"runtime fence records", "snapshot"},
		{"reverse source project", "snapshot"},
		{"reverse source snapshot", "snapshot"},
		{"database connection or request failed", "database"},
		{"original MySQL request failed", "database"},
		{"context deadline exceeded", "deadline"},
		{"signal: killed", "interrupted"},
		{"printed a", "output"},
		{"stdout must contain", "output"},
	} {
		if strings.Contains(err.Error(), failure.message) {
			return failure.code
		}
	}
	return "other"
}

func TestMongoReverseSealRefusalKeepsCLIOutputPrivate(t *testing.T) {
	for _, tc := range []struct{ message, want string }{
		{"MongoDB reverse source requires all applied account and source changes to be majority committed", "majority"},
		{"MongoDB reverse source has a writer or an undrained transaction", "drain"},
		{"MongoDB reverse forward stage coverage differs from the frozen original MySQL proof", "source_proof"},
		{"MongoDB migration command printed a fixture credential", "output"},
		{"context deadline exceeded", "deadline"},
		{"signal: killed", "interrupted"},
		{"unknown database error", "other"},
	} {
		t.Run(tc.want, func(t *testing.T) {
			err := errors.New(tc.message + " (unpublished fixture detail)")
			if got := mongoReverseSealRefusal(err); got != tc.want {
				t.Fatalf("refusal code = %q, want %q", got, tc.want)
			}
		})
	}
}

func (f mysqlMongoHandoffFixture) rejectReverseFence(t *testing.T, action string, intent executionmongo.MySQLMongoReverseFenceIntent,
	fenceSHA, source, want string,
) {
	t.Helper()
	if raw, err := f.reverseFence(t, action, intent, fenceSHA, source); err == nil || !strings.Contains(err.Error(), want) || len(raw) != 0 {
		t.Fatalf("expected reverse source fence refusal %q without a receipt: %v", want, err)
	}
}

func (f mysqlMongoHandoffFixture) assertReverseFenceReplay(t *testing.T, intent executionmongo.MySQLMongoReverseFenceIntent, digest string, expected []byte) {
	t.Helper()
	if raw, err := f.reverseFence(t, migrationMongoReverseFenceVerify, intent, digest, f.client.source); err != nil || !bytes.Equal(raw, expected) {
		t.Fatalf("independent reverse fence verification differed from the exact sealed receipt: %v", err)
	}
}

func (f mysqlMongoHandoffFixture) assertReverseFenceCount(t *testing.T, want int64) {
	t.Helper()
	filter := bson.D{{Key: "_id", Value: "reverse-source"}}
	if count, err := f.admin.Collection(mongoHandoffFixtureFence).CountDocuments(t.Context(), filter); err != nil || count != want {
		t.Fatalf("want %d reverse source fence records, got %d: %v", want, count, err)
	}
}

func (f mysqlMongoHandoffFixture) assertReverseFenceRejectsLiveData(t *testing.T, intent executionmongo.MySQLMongoReverseFenceIntent) {
	t.Helper()
	instances := f.admin.Collection("execution_engine_instances")
	filter := bson.D{{Key: "_id", Value: "fixture-reverse-live"}}
	if _, err := instances.InsertOne(t.Context(), append(filter, bson.E{Key: "role", Value: "worker"},
		bson.E{Key: "lease_until", Value: time.Now().UTC().Add(time.Hour)})); err != nil {
		t.Fatal("could not create the live Worker fixture")
	}
	f.rejectReverseFence(t, migrationMongoReverseFence, intent, "", f.client.source, "no live API or Worker")
	if _, err := instances.DeleteOne(t.Context(), filter); err != nil {
		t.Fatal("could not clear the live Worker fixture")
	}
	chunks := f.admin.Collection("execution_run_artifact_chunks")
	artifact := bson.D{{Key: "_id.sequence", Value: 1}}
	if _, err := chunks.UpdateOne(t.Context(), artifact,
		bson.D{{Key: "$set", Value: bson.D{{Key: "expires_at", Value: time.Now().UTC().Add(time.Hour)}}}}); err != nil {
		t.Fatal("could not add test artifact TTL retention")
	}
	f.rejectReverseFence(t, migrationMongoReverseFence, intent, "", f.client.source, "TTL-managed records")
	if _, err := chunks.UpdateOne(t.Context(), artifact, bson.D{{Key: "$unset", Value: bson.D{{Key: "expires_at", Value: ""}}}}); err != nil {
		t.Fatal("could not remove test artifact TTL retention")
	}
}

func (f mysqlMongoHandoffFixture) assertReverseFenceRejectsScope(t *testing.T, intent executionmongo.MySQLMongoReverseFenceIntent) {
	t.Helper()
	projects := f.admin.Collection("execution_projects")
	filter := bson.D{{Key: "_id", Value: "unrelated-reverse-project"}}
	if _, err := projects.InsertOne(t.Context(), filter); err != nil {
		t.Fatal("could not add the unrelated test project")
	}
	f.rejectReverseFence(t, migrationMongoReverseFence, intent, "", f.client.source, "exactly one authorized project")
	if _, err := projects.DeleteOne(t.Context(), filter); err != nil {
		t.Fatal("could not remove the unrelated test project")
	}
}

func (f mysqlMongoHandoffFixture) assertReverseFenceRejectsOpenTransaction(t *testing.T, intent executionmongo.MySQLMongoReverseFenceIntent) {
	t.Helper()
	session, err := f.admin.Client().StartSession()
	if err != nil {
		t.Fatal("could not create a disposable MongoDB session")
	}
	defer session.EndSession(t.Context())
	tx := mongo.NewSessionContext(t.Context(), session)
	if err := session.StartTransaction(); err != nil {
		t.Fatal("could not start a disposable MongoDB transaction")
	}
	filter := bson.D{{Key: "_id", Value: myMongoFixtureProject}}
	if err := f.admin.Collection("execution_projects").FindOne(tx, filter).Err(); err != nil {
		t.Fatal("could not retain an open MongoDB transaction over the isolated project")
	}
	f.rejectReverseFence(t, migrationMongoReverseFence, intent, "", f.client.source, "undrained transaction")
	if err := session.AbortTransaction(tx); err != nil {
		t.Fatal("could not close the test MongoDB transaction")
	}
}
