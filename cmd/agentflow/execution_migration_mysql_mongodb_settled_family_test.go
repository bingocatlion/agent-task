// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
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
	if cli == nil {
		t.Fatal("settled family fixture requires the separately linked production migration CLI")
	}
	ctx := t.Context()
	t.Log("mongo_family_lineage_phase=original-stage")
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
	t.Log("mongo_family_lineage_phase=original-tamper")
	archivedRun := bson.D{{Key: "_id", Value: myMongoFamilyGrandchild}}
	var original bson.Raw
	if err := admin.Collection("execution_run_snapshots").FindOne(ctx, archivedRun).Decode(&original); err != nil {
		t.Fatal(err)
	}
	if result, err := admin.Collection("execution_run_snapshots").UpdateOne(ctx,
		archivedRun, bson.D{{Key: "$set", Value: bson.D{{Key: "parent_run_id", Value: myMongoFamilyRoot}}}}); err != nil ||
		result.ModifiedCount != 1 {
		t.Fatalf("could not simulate candidate family lineage drift: %v", err)
	}
	reject(migrationMongoVerifyAction, mongoMigrationInvalidFixtureSecret, "native candidate data differs")
	lineageFlags := []string{"-" + mongoVerifyFamilyLineageFlag, fmt.Sprintf("-%s=%x", mongoVerifiedStageFlag, sha256.Sum256(out))}
	reject(migrationMongoVerifyAction, mongoMigrationInvalidFixtureSecret, "original native bytes differ", lineageFlags...)
	if result, err := admin.Collection("execution_run_snapshots").ReplaceOne(ctx, archivedRun, original); err != nil || result.ModifiedCount != 1 {
		t.Fatalf("could not restore the exact archived candidate family: %v", err)
	}
	testMySQLMongoFamilyLineageCLI(t, admin, run, lineageFlags, receipt.NativeSHA256)
	t.Log("mongo_forward_settled_family=staged_verified_replayed")
}

func testMySQLMongoFamilyLineageCLI(t *testing.T, admin *mongo.Database,
	run func(string, string, ...string) ([]byte, error), flags []string, originalSHA string,
) {
	ctx := t.Context()
	read := func(current, history int) []byte {
		t.Helper()
		raw, err := run(migrationMongoVerifyAction, mongoMigrationInvalidFixtureSecret, flags...)
		var witness executionmongo.MySQLMongoFamilyLineageReceipt
		if err != nil || json.Unmarshal(raw, &witness) != nil || witness.Kind != "mysql-mongodb-settled-family-lineage" || witness.Version != 1 ||
			witness.ProjectID != myMongoFamilyProject || witness.VerifiedStageSHA256 != strings.TrimPrefix(flags[1], "-"+mongoVerifiedStageFlag+"=") ||
			witness.OriginalNativeSHA256 != originalSHA || witness.OriginalRoots != 1 || witness.OriginalChildren != 3 ||
			witness.NativeCurrentChildren != current || witness.NativeHistoricalChildren != history || len(witness.NativeLineageSHA256) != 64 {
			t.Fatalf("unexpected archived/native family witness: %+v %v", witness, err)
		}
		return raw
	}
	reject := func(message string, extra ...string) {
		t.Helper()
		if raw, err := run(migrationMongoVerifyAction, mongoMigrationInvalidFixtureSecret, extra...); err == nil || len(raw) != 0 || !strings.Contains(err.Error(), message) {
			t.Fatalf("expected safe family witness refusal for %q: %v", message, err)
		}
	}
	t.Log("mongo_family_lineage_phase=pristine-lineage")
	read(0, 0)
	reject("exact verified v3 stage SHA-256", flags[0])
	reject("differs from the exact independently verified v3 stage", flags[0], "-"+mongoVerifiedStageFlag+"="+strings.Repeat("0", 64))
	reject("cannot be used with", flags[0], flags[1], "-"+mongoVerifyFrozenSourceFlag)

	// Use the real fixed lifecycle on this disposable candidate through the
	// fixture DBA. The v3 handoff and ordinary runtime still have no write grant.
	current := publishMySQLMongoFamilyFixtureNativeChildren(t, admin)
	t.Log("mongo_family_lineage_phase=mixed-lineage")
	first := read(1, 1)
	if replay := read(1, 1); !bytes.Equal(first, replay) {
		t.Fatal("independent native family witness changed on the exact same snapshot")
	}
	t.Log("mongo_family_lineage_phase=native-tamper")
	receipts := admin.Collection("execution_run_children")
	filter := bson.D{{Key: "child_run_id", Value: current.ID}}
	var receipt bson.Raw
	if err := receipts.FindOne(ctx, filter).Decode(&receipt); err != nil {
		t.Fatal(err)
	}
	if result, err := receipts.UpdateOne(ctx, filter, bson.D{{Key: "$set", Value: bson.D{{Key: "workspace_run_id", Value: myMongoFamilyRoot}}}}); err != nil || result.ModifiedCount != 1 {
		t.Fatalf("could not substitute an archived workspace into the native attempt: %v", err)
	}
	reject("native attempt crosses the original archive boundary", flags...)
	if result, err := receipts.DeleteOne(ctx, filter); err != nil || result.DeletedCount != 1 {
		t.Fatalf("could not withdraw the native attempt receipt: %v", err)
	}
	reject("native child is missing its attempt receipt", flags...)
	t.Log("mongo_family_lineage_phase=native-restoration")
	if _, err := receipts.InsertOne(ctx, receipt); err != nil {
		t.Fatal(err)
	}
	if restored := read(1, 1); !bytes.Equal(first, restored) {
		t.Fatal("independent native family witness changed after exact receipt restoration")
	}
}

func publishMySQLMongoFamilyFixtureNativeChildren(t *testing.T, admin *mongo.Database) domain.Run {
	t.Log("mongo_family_lineage_phase=native-dispatch")
	const runnerID = "family-native-fixture-runner"
	const instance = "family-native-fixture-worker"
	const rootID = "family-new-native-root"
	const nodeID = "first"
	ctx := t.Context()
	runs, err := executionmongo.OpenRunsRepo(ctx, admin)
	if err != nil {
		t.Fatal(err)
	}
	runners, err := executionmongo.OpenRunnersRepo(ctx, admin)
	if err != nil {
		t.Fatal(err)
	}
	if err := runners.RegisterRunner(domain.Runner{ID: runnerID, Status: domain.RunnerStatusOnline,
		SessionTokenHash: strings.Repeat("b", 64)}, false); err != nil {
		t.Fatal(err)
	}
	store, err := executionmongo.NewFixedTargetLifecycle(runs, executionmongo.FixedTargetSettings{PlatformRunnerIDs: []string{runnerID}, PlatformRunLimit: 1})
	if err != nil {
		t.Fatal(err)
	}
	catalog, err := executionmongo.OpenWorkflowsRepo(ctx, admin, executionmongo.WorkflowLookups{})
	if err != nil {
		t.Fatal(err)
	}
	rootWorkflow, foundRoot := catalog.Workflow("mysql-family-root-workflow")
	childWorkflow, foundChild := catalog.Workflow("mysql-family-child-workflow")
	if !foundRoot || !foundChild || len(childWorkflow.Nodes) != 1 {
		t.Fatal("native family fixture lost its staged workflow anchors")
	}
	now := time.Now().UTC().Truncate(time.Millisecond)
	root := domain.Run{ID: rootID, WorkflowID: rootWorkflow.ID, WorkflowSnapshot: rootWorkflow, Status: "running",
		OwnerInstanceID: instance, Generation: 1, LeaseUntil: now.Add(2 * time.Minute), CreatedAt: now, UpdatedAt: now,
		ExecutionContext: domain.TelemetryContext{ProjectID: myMongoFamilyProject, ResponsibleUserID: myMongoFixtureUser, RunID: rootID,
			TraceID: rootID, ExecutionPinned: true, ExecutionMode: domain.ExecutionModeRunner, ExecutionRunnerID: runnerID,
			RunnerWorkspaceLayout: domain.RunnerWorkspaceLayoutShared},
		Nodes:  map[string]*domain.NodeRun{nodeID: {NodeID: nodeID, Status: "running", Attempt: 1, StartedAt: now}},
		Events: []domain.RunEvent{{ID: "family-native-start", RunID: rootID, Type: "run.started", Timestamp: now}},
	}
	root, created, err := store.CreateDispatchedRunContext(ctx, root, runstore.Dispatch{ProjectID: myMongoFamilyProject,
		DispatchKey: "family-native-dispatch", Fingerprint: strings.Repeat("b", 64)})
	if err != nil || !created || root.AdmissionState != "held" {
		t.Fatalf("could not dispatch the new native family root: %t %v", created, err)
	}
	proposed := domain.Run{WorkflowID: childWorkflow.ID, WorkflowSnapshot: childWorkflow, Status: "running",
		ExecutionContext: root.ExecutionContext,
		Nodes:            map[string]*domain.NodeRun{childWorkflow.Nodes[0].ID: {NodeID: childWorkflow.Nodes[0].ID, Status: "pending"}}}
	proposed.ExecutionContext.ParentRunID, proposed.ExecutionContext.ParentNodeID, proposed.ExecutionContext.WorkspaceRunID = root.ID, nodeID, root.ID
	t.Log("mongo_family_lineage_phase=native-first-attempt")
	older, created, err := store.CreateOrAttachChildRun(ctx, proposed, root.OwnerInstanceID, root.Generation, 1)
	if err != nil || !created {
		t.Fatalf("could not publish the first native child attempt: %t %v", created, err)
	}
	t.Log("mongo_family_lineage_phase=native-first-settlement")
	if err := store.TryAcquireRunLease(older.ID, instance, older.Generation, time.Minute); err != nil {
		t.Fatal(err)
	}
	older, ok := store.RunState(older.ID)
	if !ok {
		t.Fatal("lost the first native child attempt before settlement")
	}
	older.Status = "succeeded"
	for _, node := range older.Nodes {
		node.Status, node.Attempt = "succeeded", 1
	}
	if err := store.PutRun(older); err != nil {
		t.Fatal(err)
	}
	if err := store.ReleaseRunLease(older.ID, older.OwnerInstanceID, older.Generation); err != nil {
		t.Fatal(err)
	}
	root, ok = store.RunState(root.ID)
	if !ok || root.Nodes[nodeID] == nil || root.Nodes[nodeID].ChildRunID != older.ID {
		t.Fatal("lost the native parent pointer before publishing the next attempt")
	}
	root.Nodes[nodeID].ChildRunID, root.Nodes[nodeID].Attempt = "", 2
	if err := store.PutRun(root); err != nil {
		t.Fatal(err)
	}
	t.Log("mongo_family_lineage_phase=native-next-attempt")
	current, created, err := store.CreateOrAttachChildRun(ctx, proposed, root.OwnerInstanceID, root.Generation, 2)
	if err != nil || !created || current.ID == older.ID || current.ExecutionContext.WorkspaceRunID != root.ID {
		t.Fatalf("could not publish an independent second native child attempt: %t %v", created, err)
	}
	return current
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
