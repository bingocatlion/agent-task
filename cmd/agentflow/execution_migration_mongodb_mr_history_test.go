// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"io"
	"os"
	"strings"
	"testing"

	"agentflow/internal/executionstorage"
	executionmongo "agentflow/internal/runstore/mongodb"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

func prepareMySQLMongoHistoryOffline(t *testing.T) (source, reader *sql.DB, admin, journal *mongo.Database, candidateID string, cli *mysqlMongoMigrationFixtureCLI) {
	t.Helper()
	const prefix = "MANTIS_EXECUTION_TEST_MYSQL_MONGODB_"
	keys := []string{"SOURCE_ADMIN_DSN", "SOURCE_READER_DSN", "MONGO_ADMIN_URI", "MONGO_STAGER_URI", "MONGO_READER_URI", "DATABASE", "JOURNAL_DATABASE"}
	config := make(map[string]string, len(keys))
	for _, key := range keys {
		if value := os.Getenv(prefix + key); value != "" {
			config[key] = value
		}
	}
	if len(config) == 0 {
		t.Skip("requires separate disposable MySQL and authenticated MongoDB replica-set fixtures")
	}
	if len(config) != len(keys) || !strings.HasPrefix(config["DATABASE"], "mantis_test_") ||
		!strings.HasPrefix(config["JOURNAL_DATABASE"], "mantis_test_") || config["DATABASE"] == config["JOURNAL_DATABASE"] {
		t.Fatal("set all MySQL to MongoDB fixture settings and distinct mantis_test_ MongoDB names")
	}
	ctx := t.Context()
	source, reader = guardedBatchMySQL(t, config["SOURCE_ADMIN_DSN"]), guardedBatchMySQL(t, config["SOURCE_READER_DSN"])
	checkMySQLMongoSourceFixture(t, source, reader)
	admin, adminAccount := mongoMigrationFixtureClient(t, config["MONGO_ADMIN_URI"], config["DATABASE"])
	_, stageAccount := mongoMigrationFixtureClient(t, config["MONGO_STAGER_URI"], config["DATABASE"])
	_, verifyAccount := mongoMigrationFixtureClient(t, config["MONGO_READER_URI"], config["DATABASE"])
	verifyMongoMigrationFixtureEmpty(t, admin)
	if err := (executionDatabase{driver: "mysql", mysql: config["SOURCE_ADMIN_DSN"]}).administer(ctx, "init", io.Discard); err != nil {
		t.Fatal(err)
	}
	if _, err := executionmongo.ApplyExecutionCatalog(ctx, admin, true); err != nil {
		t.Fatal(err)
	}
	journal = admin.Client().Database(config["JOURNAL_DATABASE"])
	if err := journal.CreateCollection(ctx, myMongoFixtureJournal); err != nil {
		t.Fatal(err)
	}
	seedMySQLMongoProjectFixture(t, source, admin)
	candidateID, err := executionmongo.IdentifyMySQLMongoCandidate(ctx, admin, journal.Name())
	if err != nil {
		t.Fatal(err)
	}
	candidate := executionmongo.MySQLMongoCandidate{Database: admin.Name(), JournalDatabase: journal.Name(), IdentitySHA256: candidateID,
		Administrator: adminAccount, Stager: stageAccount, Reader: verifyAccount}
	installMySQLMongoFixtureRuntimeFence(t, admin, candidate)
	cli = newMySQLMongoMigrationFixtureCLI(t, config, candidate)
	if cli == nil {
		t.Fatal("offline history requires the CLI linked from the tested source")
	}
	return source, reader, admin, journal, candidateID, cli
}

func TestMySQLMongoMRHistoryArchiveOffline(t *testing.T) {
	ctx := t.Context()
	source, reader, admin, journal, candidateID, cli := prepareMySQLMongoHistoryOffline(t)
	legacy, err := executionstorage.PlanMySQLMongoProjectExportWithIssueDispatch(ctx, reader, myMongoFixtureProject)
	if err != nil {
		t.Fatal(err)
	}
	empty, err := executionstorage.PlanMySQLMongoProjectExportWithMRHistory(ctx, reader, myMongoFixtureProject)
	if err != nil || empty.MRHistoryVersion != 1 || empty.Counts.MRHistoryRows != 0 || empty.SourceSHA256 == legacy.SourceSHA256 {
		t.Fatalf("the verified empty ledger must differ from an omitted ledger: %+v %v", empty, err)
	}

	mysqlExecFixture(t, source, "INSERT INTO issues (id, project_id, payload) VALUES ('unrelated-issue','unrelated-sql-project','{}')")
	mysqlExecFixture(t, source, `INSERT INTO mr_delivery_states (mr_project,mr_iid,issue_id,state,target_branch,merged_at,checked_at,mr_url,registered_by)
		VALUES
		('example/ledger',2,?,'merged','main','2026-10-03 09:08:07.654','2026-10-03 10:01:02.987',NULL,?),
		('example/ledger',10,?,'opened','',NULL,NULL,'',NULL),
		('other/private',1,'unrelated-issue','merged','unrelated',NULL,NULL,'private-fixture-marker',NULL)`,
		myMongoFixtureIssue, myMongoFixtureUser, myMongoFixtureIssue)
	plan, err := executionstorage.PlanMySQLMongoProjectExportWithMRHistory(ctx, reader, myMongoFixtureProject)
	if err != nil || plan.MRHistoryVersion != 1 || plan.Counts.MRHistoryRows != 2 || plan.SourceSHA256 == empty.SourceSHA256 {
		t.Fatalf("unexpected exact MR source plan: %+v %v", plan, err)
	}
	if again, err := executionstorage.PlanMySQLMongoProjectExportWithIssueDispatch(ctx, reader, myMongoFixtureProject); err != nil || again != legacy {
		t.Fatalf("the existing export must retain the original digest: %v", err)
	}
	intent := executionmongo.MySQLMongoProjectMigration{
		BatchID: "mr-history-offline", ProjectID: myMongoFixtureProject,
		SourceIdentitySHA256: plan.SourceIdentitySHA256, SourceSHA256: plan.SourceSHA256, TargetIdentitySHA256: candidateID,
	}
	flag := "-" + mongoMRHistoryFlag
	body, err := cli.run(ctx, migrationMongoPlanAction, intent, cli.source, flag)
	var cliPlan executionstorage.MySQLMongoProjectExportPlan
	if err != nil || json.Unmarshal(body, &cliPlan) != nil || cliPlan != plan {
		t.Fatalf("CLI plan failed to reproduce the original ledger digest: %v", err)
	}
	mysqlExecFixture(t, source, "SET PERSIST super_read_only = ON")
	t.Cleanup(func() {
		mysqlExecFixture(t, source, "RESET PERSIST IF EXISTS super_read_only")
		mysqlExecFixture(t, source, "SET GLOBAL super_read_only = OFF")
		mysqlExecFixture(t, source, "SET GLOBAL read_only = OFF")
	})
	if body, err := cli.run(ctx, migrationMongoStageAction, intent, cli.source); err == nil ||
		!strings.Contains(err.Error(), "source digest changed") || len(body) != 0 {
		t.Fatalf("a legacy stage accepted the history-qualified digest without its opt-in: %v", err)
	}
	body, err = cli.run(ctx, migrationMongoStageAction, intent, cli.source, flag)
	var receipt executionmongo.MySQLMongoProjectReceipt
	if err != nil || json.Unmarshal(body, &receipt) != nil || receipt.MRHistoryVersion != 1 ||
		receipt.MRHistoryRowCount != 2 || receipt.TargetWriteAuthorized || receipt.SourceSHA256 != plan.SourceSHA256 {
		t.Fatalf("CLI did not commit the exact offline MR history receipt: %v", err)
	}
	ctx = context.WithoutCancel(ctx)
	replay, err := cli.run(ctx, migrationMongoStageAction, intent, "", flag)
	if err != nil || !bytes.Equal(body, replay) {
		t.Fatalf("source-free exact replay failed: %v", err)
	}
	verify, err := cli.run(ctx, migrationMongoVerifyAction, intent, mongoMigrationInvalidFixtureSecret)
	if err != nil || !bytes.Equal(body, verify) {
		t.Fatalf("independent read-only verification failed: %v", err)
	}

	collection := journal.Collection(myMongoFixtureJournal)
	filter := bson.D{{Key: "kind", Value: "mr_history_observation"}}
	cursor, err := collection.Find(ctx, filter)
	if err != nil {
		t.Fatal(err)
	}
	var rows []struct {
		Index int64  `bson:"_id"`
		Data  []byte `bson:"data"`
	}
	if err := cursor.All(ctx, &rows); err != nil || len(rows) != 2 {
		t.Fatalf("incorrect journal MR history count: %v", err)
	}
	for _, row := range rows {
		if bytes.Contains(row.Data, []byte("private-fixture-marker")) {
			t.Fatal("foreign project MR bytes leaked into the scoped archive")
		}
	}
	if count, err := admin.Collection("execution_mr_delivery_states").CountDocuments(ctx, bson.D{}); err != nil || count != 0 {
		t.Fatal("archive must not become live delivery evidence")
	}
	changed := bytes.Replace(rows[0].Data, []byte("example/ledger"), []byte("changed/ledger"), 1)
	if bytes.Equal(changed, rows[0].Data) {
		t.Fatal("test MR document does not contain its expected source key")
	}
	if _, err := collection.UpdateOne(ctx, bson.D{{Key: "_id", Value: rows[0].Index}},
		bson.D{{Key: "$set", Value: bson.D{{Key: "data", Value: changed}}}}); err != nil {
		t.Fatal(err)
	}
	if body, err := cli.run(ctx, migrationMongoVerifyAction, intent, mongoMigrationInvalidFixtureSecret); err == nil ||
		!strings.Contains(err.Error(), "typed source proof differs") || len(body) != 0 {
		t.Fatalf("independent verifier accepted a modified historical MR cell: %v", err)
	}
}
