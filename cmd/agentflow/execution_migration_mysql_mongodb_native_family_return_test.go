// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"bytes"
	"database/sql"
	"encoding/json"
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

func settleMySQLMongoNativeFamilyForReturn(t *testing.T, admin *mongo.Database, cli *mysqlMongoMigrationFixtureCLI,
	stage executionmongo.MySQLMongoProjectMigration, forwardReceipt []byte,
) ([]string, string) {
	ctx := t.Context()
	current := publishMySQLMongoFamilyFixtureNativeChildren(t, admin)
	rootID, nodeID := current.ExecutionContext.ParentRunID, current.ExecutionContext.ParentNodeID
	runs, err := executionmongo.OpenRunsRepo(ctx, admin)
	if err != nil {
		t.Fatal(err)
	}
	store, err := executionmongo.NewFixedTargetLifecycle(runs, executionmongo.FixedTargetSettings{
		PlatformRunnerIDs: []string{current.ExecutionContext.ExecutionRunnerID}, PlatformRunLimit: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	root, ok := store.RunState(rootID)
	if !ok || root.Nodes[nodeID] == nil || root.Nodes[nodeID].ChildRunID != current.ID {
		t.Fatal("native family root lost its second attempt before settling")
	}
	if err := store.TryAcquireRunLease(current.ID, root.OwnerInstanceID, current.Generation, time.Minute); err != nil {
		t.Fatal(err)
	}
	current, ok = store.RunState(current.ID)
	if !ok {
		t.Fatal("native family lost its current child before settling")
	}
	current.Status = "succeeded"
	for _, node := range current.Nodes {
		node.Status, node.Attempt = "succeeded", 1
	}
	if err := store.PutRun(current); err != nil {
		t.Fatal(err)
	}
	if err := store.ReleaseRunLease(current.ID, current.OwnerInstanceID, current.Generation); err != nil {
		t.Fatal(err)
	}
	root.Status = "succeeded"
	root.Nodes[nodeID].Status, root.Nodes[nodeID].Attempt = "succeeded", 3
	if err := store.PutRun(root); err != nil {
		t.Fatal(err)
	}
	if err := store.ReleaseRunLease(root.ID, root.OwnerInstanceID, root.Generation); err != nil {
		t.Fatal(err)
	}
	if cleaned, err := store.ClaimRunWorkspaceCleanup(root.ID, time.Now().UTC()); err != nil || !cleaned {
		t.Fatalf("native family could not settle the shared workspace: %t %v", cleaned, err)
	}
	runners, err := executionmongo.OpenRunnersRepo(ctx, admin)
	if err != nil {
		t.Fatal(err)
	}
	if err := runners.DeregisterRunner(root.ExecutionContext.ExecutionRunnerID, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	var ids []string
	if err := admin.Collection("execution_run_children").Distinct(ctx, "child_run_id",
		bson.D{{Key: "_id.parent_run_id", Value: root.ID}}).Decode(&ids); err != nil || len(ids) != 2 || !slices.Contains(ids, current.ID) {
		t.Fatal("native family did not publish two independent attempt receipts")
	}
	ids = append(ids, root.ID)
	slices.Sort(ids)
	var witness executionmongo.MySQLMongoFamilyLineageReceipt
	lineage, err := cli.run(ctx, migrationMongoVerifyAction, stage, mongoMigrationInvalidFixtureSecret,
		"-"+mongoVerifyFamilyLineageFlag, "-"+mongoVerifiedStageFlag+"="+mongoReverseFixtureSHA(forwardReceipt))
	if err != nil || json.Unmarshal(lineage, &witness) != nil || witness.NativeCurrentChildren != 1 || witness.NativeHistoricalChildren != 1 {
		t.Fatalf("the independent reader did not confirm the current and historical settled family: %v", err)
	}
	return ids, mongoReverseFixtureSHA(lineage)
}

func testMySQLNativeFamilyOrdinaryReadback(t *testing.T, cli *mysqlMongoMigrationFixtureCLI, original executionmongo.MySQLMongoOfflineFamilyReturn,
	target reverseCandidateFixture, planSHA, stageSHA string,
) {
	ctx := t.Context()
	verify := func(sha string) ([]byte, error) {
		return offlineFamilyReturnFixtureCLI(t, cli, original, target, migrationMongoReverseVerify, planSHA, true,
			"-"+mongoVerifyFamilySQLReadbackFlag, "-"+mongoReverseVerifiedStageFlag+"="+sha)
	}
	if raw, err := verify(strings.Repeat("0", 64)); err == nil || len(raw) != 0 || !strings.Contains(err.Error(), "differs from the independently verified v6 stage") {
		t.Fatalf("ordinary MySQL family readback accepted an unrelated stage receipt: %v", err)
	}
	if got, err := repo.VerifyMySQLMongoNativeFamilyReadback(ctx, target.admin, original.MySQLCandidateIntent(target.binding, planSHA), stageSHA); err == nil ||
		got.Kind != "" || !strings.Contains(err.Error(), "differs from its explicit identity") {
		t.Fatalf("ordinary MySQL family readback accepted the DBA instead of the dedicated verifier: %v", err)
	}
	first, err := verify(stageSHA)
	var receipt repo.MySQLMongoNativeFamilyReadback
	if err != nil || json.Unmarshal(first, &receipt) != nil || receipt.Kind != "mongodb-mysql-native-family-readback" || receipt.Version != 1 ||
		receipt.ProjectID != original.Stage.ProjectID || receipt.VerifiedStageSHA256 != stageSHA || len(receipt.CandidateIdentitySHA256) != 64 ||
		len(receipt.RunReadbackSHA256) != 64 || receipt.Runs != 7 || receipt.Dispatches != 2 || receipt.NativeCurrentChildren != 1 ||
		receipt.NativeHistoricalChildren != 1 || receipt.RuntimeWriterAuthorized {
		t.Fatalf("unexpected independently authenticated ordinary MySQL family readback: %+v %v", receipt, err)
	}
	if replay, err := verify(stageSHA); err != nil || !bytes.Equal(replay, first) {
		t.Fatalf("source-free ordinary MySQL family readback changed on exact replay: %v", err)
	}
	t.Log("mongo_native_family_mysql_readback=verified_without_authorization")
}

func verifyMySQLMongoNativeFamilySQL(t *testing.T, admin, reader *sql.DB, intent executionstorage.MongoMySQLReverseCandidateIntent, nativeIDs []string, stageSHA string) {
	ctx := t.Context()
	var children, current, older int
	var rootID string
	const evidence = executionstorage.MongoMySQLNativeFamilyAttemptsTable
	err := reader.QueryRowContext(ctx, `SELECT COUNT(*), MIN(e.parent_run_id),
		COALESCE(SUM(e.current_attachment AND e.attempt=2 AND e.parent_attempt=3 AND JSON_UNQUOTE(JSON_EXTRACT(n.payload,'$.childRunId'))=c.id), 0),
		COALESCE(SUM(NOT e.current_attachment AND e.attempt=1 AND e.parent_attempt=3 AND JSON_UNQUOTE(JSON_EXTRACT(n.payload,'$.childRunId'))<>c.id), 0)
		FROM `+evidence+` e
		JOIN runs c ON c.id=e.child_run_id AND c.quota_parent_run_id=e.parent_run_id AND c.quota_project_id=e.project_id
		JOIN runs p ON p.id=e.parent_run_id AND p.status='succeeded' AND p.workspace_cleaned_at IS NOT NULL
		JOIN run_nodes n ON n.run_id=p.id AND n.node_id=e.parent_node_id AND n.attempt=e.parent_attempt
		WHERE c.status='succeeded' AND c.lease_until IS NULL AND c.owner_instance_id='' AND c.workflow_id=e.workflow_id
		AND JSON_UNQUOTE(JSON_EXTRACT(c.execution_context,'$.parentRunId'))=p.id
		AND JSON_UNQUOTE(JSON_EXTRACT(c.execution_context,'$.parentNodeId'))=n.node_id
		AND JSON_UNQUOTE(JSON_EXTRACT(c.execution_context,'$.workspaceRunId'))=e.workspace_run_id AND e.workspace_run_id=p.id
		AND NOT EXISTS (SELECT 1 FROM run_dispatch_keys d WHERE d.run_id=c.id)`).Scan(&children, &rootID, &current, &older)
	if err != nil || children != 2 || current != 1 || older != 1 || !slices.Contains(nativeIDs, rootID) {
		t.Fatalf("SQL readback changed current or historical child identity, parent attempt, dispatch or workspace: %v", err)
	}
	var key string
	if err := reader.QueryRowContext(ctx, `SELECT dispatch_key FROM run_dispatch_keys WHERE run_id=?`, rootID).Scan(&key); err != nil || key != "family-native-dispatch" {
		t.Fatal("SQL return lost the native root's exact original dispatch")
	}
	if _, err := executionstorage.DecideMongoMySQLReverseHandoff(ctx, reader, executionstorage.MongoMySQLReverseHandoffIntent{Stage: intent}, true, nil); err == nil || !strings.Contains(err.Error(), "no MySQL runtime write authority") {
		t.Fatalf("a native family stage acquired reverse runtime authority without a production handoff: %v", err)
	}
	if err := executionstorage.CheckMySQLReverseRuntimeStartup(ctx, reader, nil); err == nil || !strings.Contains(err.Error(), "fenced for offline staging") {
		t.Fatalf("ordinary SQL startup accepted the isolated v6 readback candidate: %v", err)
	}
	mysqlExecFixture(t, admin, "RENAME TABLE "+mongoReverseCandidateFixtureJournal+" TO fixture_retained_mongo_reverse_stage")
	startupErr := executionstorage.CheckMySQLReverseRuntimeStartup(ctx, reader, nil)
	configuredStartupErr := executionstorage.CheckMySQLReverseRuntimeStartup(ctx, reader, &executionstorage.MySQLReverseRuntimeIntent{
		CandidateIdentitySHA256: strings.Repeat("a", 64), AuthorizationSHA256: stageSHA, ProcessRole: "worker",
	})
	mysqlExecFixture(t, admin, "RENAME TABLE fixture_retained_mongo_reverse_stage TO "+mongoReverseCandidateFixtureJournal)
	for _, err := range []error{startupErr, configuredStartupErr} {
		if err == nil || !strings.Contains(err.Error(), "native family MySQL candidate is fenced for offline staging") {
			t.Fatalf("SQL startup ignored the durable v6 attempt marker with the stage journal absent: %v", err)
		}
	}
	mysqlExecFixture(t, admin, "UPDATE "+evidence+" SET parent_attempt=2 WHERE current_attachment=1")
	if checked, err := executionstorage.VerifyMongoMySQLReverseCandidate(ctx, reader, intent); err == nil || checked.Kind != "" ||
		!strings.Contains(err.Error(), "content differs from the exact typed MongoDB manifest") {
		t.Fatalf("SQL verification accepted modified parent attempt evidence: %v", err)
	}
	if checked, err := repo.VerifyMySQLMongoNativeFamilyReadback(ctx, reader, intent, stageSHA); err == nil || checked.Kind != "" ||
		!strings.Contains(err.Error(), "content differs from the exact typed MongoDB manifest") {
		t.Fatalf("ordinary MySQL family readback accepted modified parent attempt evidence: %v", err)
	}
	mysqlExecFixture(t, admin, "UPDATE "+evidence+" SET parent_attempt=3 WHERE current_attachment=1")
}
