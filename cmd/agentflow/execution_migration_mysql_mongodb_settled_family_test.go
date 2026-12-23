// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"os"
	"slices"
	"strconv"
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

func insertMySQLMongoFamilyFixtureDoc(t *testing.T, db *mongo.Database, collection string, doc bson.D) {
	t.Helper()
	if _, err := db.Collection(collection).InsertOne(t.Context(), doc); err != nil {
		t.Fatal(err)
	}
}

func testMySQLMongoSettledFamilyCLI(t *testing.T, source, reader *sql.DB, admin, verifier, journal *mongo.Database,
	cli *mysqlMongoMigrationFixtureCLI, candidate executionmongo.MySQLMongoCandidate,
) {
	t.Helper()
	if cli == nil {
		t.Fatal("settled family fixture requires the separately linked production migration CLI")
	}
	ctx := t.Context()
	familyFlag := "-" + mongoSettledFamiliesFlag
	plan, err := executionstorage.PlanMySQLMongoProjectExportWithHistory(ctx, reader, myMongoFamilyProject,
		executionstorage.MySQLMongoOfflineHistory{SettledFamilies: true})
	if err != nil || plan.Version != executionstorage.MySQLMongoSettledFamilyExportVersion ||
		plan.OriginalRunID != myMongoFamilyRoot || plan.Counts.RootRuns != 1 || plan.Counts.ChildRuns != 3 ||
		plan.Counts.PresentDispatches != 1 || plan.Counts.Logs != 1 || plan.Counts.Artifacts != 1 {
		t.Fatalf("unexpected v3 settled family source plan: %+v %v", plan, err)
	}
	intent := executionmongo.MySQLMongoProjectMigration{BatchID: "mysql-mongo-settled-family-v3", ProjectID: plan.ProjectID,
		SourceIdentitySHA256: plan.SourceIdentitySHA256, SourceSHA256: plan.SourceSHA256, TargetIdentitySHA256: candidate.IdentitySHA256}
	returnDSN := os.Getenv("MANTIS_EXECUTION_TEST_MYSQL_MONGODB_OFFLINE_FAMILY_RETURN_DSN")
	if returnDSN != "" {
		prepareMySQLMongoOfflineFamilyOriginal(t, source, intent)
	}
	run := func(action, sourceDSN string, extra ...string) ([]byte, error) {
		attempt, cancel := context.WithTimeout(ctx, 45*time.Second)
		defer cancel()
		return cli.run(attempt, action, intent, sourceDSN, extra...)
	}
	var cliPlan executionstorage.MySQLMongoProjectExportPlan
	out, err := run(migrationMongoPlanAction, cli.source, familyFlag)
	if err != nil || json.Unmarshal(out, &cliPlan) != nil || cliPlan != plan {
		t.Fatalf("production CLI did not reproduce the exact settled family plan: %v", err)
	}
	reject := func(action, sourceDSN, message string, extra ...string) {
		t.Helper()
		if out, err := run(action, sourceDSN, extra...); err == nil || len(out) != 0 || !strings.Contains(err.Error(), message) {
			t.Fatalf("expected %s to refuse with %q: %v", action, message, err)
		}
	}
	requireEmpty := func() {
		t.Helper()
		for _, coll := range []*mongo.Collection{admin.Collection("execution_run_snapshots"), admin.Collection("execution_run_entries"),
			admin.Collection("execution_dispatch_commands"), admin.Collection("execution_dispatch_keys"), admin.Collection("execution_run_artifact_blobs"),
			admin.Collection("execution_run_artifact_chunks"), journal.Collection(myMongoFixtureJournal)} {
			if count, err := coll.CountDocuments(ctx, bson.D{}); err != nil || count != 0 {
				t.Fatalf("rejected family stage left %d records in %s: %v", count, coll.Name(), err)
			}
		}
	}
	setCurrent := func(id string) {
		t.Helper()
		mysqlExecFixture(t, source, `UPDATE run_nodes SET payload = JSON_SET(payload, '$.childRunId', ?) WHERE run_id = ? AND node_id = 'first'`, id, myMongoFamilyRoot)
	}
	freeze := func() { t.Helper(); mysqlExecFixture(t, source, "SET PERSIST super_read_only = ON") }
	unfreeze := func() {
		t.Helper()
		mysqlExecFixture(t, source, "RESET PERSIST IF EXISTS super_read_only")
		mysqlExecFixture(t, source, "SET GLOBAL super_read_only = OFF")
		mysqlExecFixture(t, source, "SET GLOBAL read_only = OFF")
	}
	t.Cleanup(unfreeze)
	reject(migrationMongoStageAction, cli.source, "super_read_only", familyFlag)
	setCurrent(myMongoFamilyDetached)
	freeze()
	reject(migrationMongoStageAction, cli.source, "source digest changed", familyFlag)
	reject(migrationMongoVerifyAction, mongoMigrationInvalidFixtureSecret, "not committed")
	requireEmpty()

	unfreeze()
	setCurrent(myMongoFamilyChild)
	freeze()
	// Force the final receipt write to fail after the family data has reached
	// the transaction. This exercises candidate cleanup separately from drift.
	reject(migrationMongoStageAction, cli.source, "candidate write failed", familyFlag)
	requireEmpty()
	if err := journal.RunCommand(ctx, bson.D{{Key: "collMod", Value: myMongoFixtureJournal},
		{Key: "validator", Value: bson.D{}}, {Key: "writeConcern", Value: bson.D{{Key: "w", Value: "majority"}}}}).Err(); err != nil {
		t.Fatal(err)
	}
	out, err = run(migrationMongoStageAction, cli.source, familyFlag)
	var receipt executionmongo.MySQLMongoProjectReceipt
	if err != nil || json.Unmarshal(out, &receipt) != nil || receipt.Version != plan.Version || receipt.TargetWriteAuthorized ||
		receipt.OriginalRunID != myMongoFamilyRoot || receipt.RootCount != 1 || receipt.ChildCount != 3 ||
		receipt.DispatchCount != 1 || receipt.MySQLMongoProjectMigration != intent {
		t.Fatalf("unexpected committed settled family stage: %+v %v", receipt, err)
	}
	for _, sourceDSN := range []string{"", mongoMigrationInvalidFixtureSecret} {
		if replay, err := run(migrationMongoStageAction, sourceDSN, familyFlag); err != nil || !bytes.Equal(replay, out) {
			t.Fatalf("source-free family CLI stage changed its exact receipt: %v", err)
		}
	}
	if verified, err := run(migrationMongoVerifyAction, mongoMigrationInvalidFixtureSecret); err != nil || !bytes.Equal(verified, out) {
		t.Fatalf("independent source-free family CLI verification changed its exact receipt: %v", err)
	}
	if _, err := run(migrationMongoVerifyAction, cli.source, "-"+mongoVerifyFrozenSourceFlag); err != nil {
		t.Fatalf("independent frozen original family verification failed: %v", err)
	}
	checkMySQLMongoFamilyNormalReads(t, verifier)
	for _, edge := range []struct {
		child, parent string
		physical      bool
	}{
		{myMongoFamilyChild, myMongoFamilyRoot, true},
		{myMongoFamilyGrandchild, myMongoFamilyChild, false},
	} {
		var proofDoc struct{ Data []byte }
		prefixed := strconv.Itoa(len(edge.child)) + ":" + edge.child + edge.child
		err := verifier.Client().Database(journal.Name()).Collection(myMongoFixtureJournal).FindOne(ctx,
			bson.D{{Key: "kind", Value: "family_member"}, {Key: "source_id", Value: prefixed}}).Decode(&proofDoc)
		var fields []json.RawMessage
		var member executionstorage.MySQLMongoFamilyMember
		if err != nil || json.Unmarshal(proofDoc.Data, &fields) != nil || len(fields) != 2 || json.Unmarshal(fields[1], &member) != nil ||
			member.ParentRunID != edge.parent || member.QuotaParentRunID.Valid != edge.physical ||
			edge.physical && member.QuotaParentRunID.String != edge.parent {
			t.Fatalf("settled family proof lost physical versus legacy JSON parent for %q: %v", edge.child, err)
		}
	}
	if returnDSN != "" {
		testMySQLMongoOfflineFamilyReturn(t, returnDSN, source, reader, admin, verifier, cli, candidate, intent, plan, out)
		return
	}
	if result, err := admin.Collection("execution_run_snapshots").UpdateOne(ctx,
		bson.D{{Key: "_id", Value: myMongoFamilyGrandchild}}, bson.D{{Key: "$set", Value: bson.D{{Key: "parent_run_id", Value: myMongoFamilyRoot}}}}); err != nil ||
		result.ModifiedCount != 1 {
		t.Fatalf("could not simulate candidate family lineage drift: %v", err)
	}
	reject(migrationMongoVerifyAction, mongoMigrationInvalidFixtureSecret, "native candidate data differs")
	t.Log("mongo_forward_settled_family=staged_verified_replayed")
}

func checkMySQLMongoFamilyNormalReads(t *testing.T, db *mongo.Database) {
	t.Helper()
	ctx := t.Context()
	repo, err := executionmongo.OpenRunsRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	root, err := repo.RunForDispatch(myMongoFamilyProject, myMongoFamilyKey, strings.Repeat("a", 64))
	if err != nil || root.ID != myMongoFamilyRoot || root.Nodes["first"] == nil || root.Nodes["first"].ChildRunID != myMongoFamilyChild {
		t.Fatalf("normal dispatch read lost original root or current child: %v", err)
	}
	for _, edge := range []struct{ id, parent, node, child string }{
		{myMongoFamilyChild, myMongoFamilyRoot, "first", myMongoFamilyGrandchild},
		{myMongoFamilyDetached, myMongoFamilyRoot, "first", ""},
		{myMongoFamilyGrandchild, myMongoFamilyChild, "more", ""},
	} {
		run, err := repo.RunWithNodes(edge.id)
		if err != nil || run.ID != edge.id || run.ExecutionContext.ParentRunID != edge.parent ||
			run.ExecutionContext.ParentNodeID != edge.node || run.ExecutionContext.WorkspaceRunID != myMongoFamilyRoot ||
			run.ExecutionContext.ExecutionRunnerID != myMongoFamilyRunner || run.ExecutionContext.RunnerWorkspaceLayout != domain.RunnerWorkspaceLayoutShared ||
			run.ExecutionContext.TraceID != myMongoFamilyRoot || run.ExecutionContext.ProjectID != myMongoFamilyProject {
			t.Fatalf("ordinary Run read lost original family identity for %q: %v", edge.id, err)
		}
		if edge.child != "" && (run.Nodes["more"] == nil || run.Nodes["more"].ChildRunID != edge.child) {
			t.Fatal("ordinary child read lost the second-level current child")
		}
		if err := repo.RequireRunRestartable(edge.id); !errors.Is(err, runstore.ErrRunDispatchClosed) {
			t.Fatalf("child %q lost the inherited root dispatch fence: %v", edge.id, err)
		}
	}
	children, err := repo.DispatchChildRunIDs(myMongoFamilyRoot)
	if err != nil || !slices.Equal(children, []string{myMongoFamilyChild, myMongoFamilyDetached}) {
		t.Fatalf("ordinary reverse lineage lookup lost an earlier attempt: %v %v", children, err)
	}
	access, found, err := repo.RunAccess(myMongoFamilyGrandchild)
	if err != nil || !found || access.ProjectID != myMongoFamilyProject || access.ResponsibleUserID != myMongoFixtureUser {
		t.Fatalf("linked-Issue child lost ordinary project access: %v", err)
	}
	page, err := repo.QueryRunLogs(myMongoFamilyGrandchild, "", 0, 0, true, false, 5)
	if err != nil || page.Sequence != 9 || len(page.Logs) != 1 || page.Logs[0].ID != "family-original-log" {
		t.Fatalf("nested Run log or cursor differs: %v", err)
	}
	_, stream, err := repo.OpenArtifactContent(ctx, myMongoFamilyGrandchild, "family-original-artifact")
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	artifact, err := io.ReadAll(stream)
	if err != nil || string(artifact) != "original family evidence" {
		t.Fatalf("normal child artifact bytes differ: %v", err)
	}
}
