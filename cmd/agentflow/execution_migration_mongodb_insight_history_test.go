// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	executionmongo "agentflow/internal/runstore/mongodb"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestMySQLMongoInsightHistoryArchiveOffline(t *testing.T) {
	ctx := t.Context()
	source, reader, admin, journal, candidateID, cli := prepareMySQLMongoHistoryOffline(t)
	at := time.Date(2026, 10, 3, 9, 8, 7, 654000000, time.UTC)
	history := executionstorage.MySQLMongoOfflineHistory{MR: true, Insight: true}
	legacy, err := executionstorage.PlanMySQLMongoProjectExportWithMRHistory(ctx, reader, myMongoFixtureProject)
	if err != nil {
		t.Fatal(err)
	}
	empty, err := executionstorage.PlanMySQLMongoProjectExportWithHistory(ctx, reader, myMongoFixtureProject, history)
	if err != nil || empty.MRHistoryVersion != 1 || empty.InsightHistoryVersion != 1 || empty.Counts.InsightHistoryRows != 0 ||
		empty.SourceSHA256 == legacy.SourceSHA256 {
		t.Fatalf("verified empty Insight history must differ from omitted Insight history: %+v, %v", empty, err)
	}
	encode := func(value any) []byte {
		t.Helper()
		result, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		return result
	}
	hash := func(value []byte) string {
		sum := sha256.Sum256(value)
		return hex.EncodeToString(sum[:])
	}
	for _, item := range []struct{ sourceID, projectID, marker string }{
		{"local-source", myMongoFixtureProject, "credential-fixture-marker"},
		{"foreign-source", "unrelated-sql-project", "foreign-fixture-marker"},
	} {
		def := domain.InsightSource{ID: item.sourceID, ProjectID: item.projectID, Name: item.marker, TokenPrefix: item.marker,
			UserMappings: map[string]int64{`actor "mapped"\key`: myMongoFixtureUser, "unused-mapping": myMongoFixtureUser},
			CreatedAt:    at.Add(-time.Hour), ExpiresAt: at.Add(time.Hour)}
		mysqlExecFixture(t, source, "INSERT INTO insight_sources (id,project_id,token_hash,payload,expires_at) VALUES (?,?,?,?,?)",
			item.sourceID, item.projectID, hash([]byte(item.marker)), encode(def), def.ExpiresAt)
		execution := domain.InsightExecution{ID: item.sourceID + "-event", ExternalExecutionID: "external-execution", Type: "workflow_execution",
			Workflow: domain.InsightWorkflow{ID: "smoke", Name: item.projectID + " fixture workflow"}, ExternalUserID: `actor "mapped"\key`,
			URL: "https://example.invalid/run?credential=fixture-url-secret", StartedAt: at.Add(-time.Second), FinishedAt: at,
			Status: "succeeded", Usage: []domain.InsightUsage{{Provider: "fixture", Model: "fixture", InputTokens: 123, CostStatus: "unknown"}}}
		body := encode(execution)
		mysqlExecFixture(t, source, `INSERT INTO insight_executions
			(id,execution_key,source_id,project_id,user_id,payload,content_hash,finished_at,received_at)
			VALUES (?,?,?,?,?,?,?,?,?)`,
			hash([]byte(item.sourceID+"\x00"+execution.ID)), hash([]byte(item.sourceID+"\x00"+execution.ExternalExecutionID)),
			item.sourceID, item.projectID, myMongoFixtureUser, body, hash(body), at, at.Add(time.Second))
	}
	mysqlExecFixture(t, source, "UPDATE insight_executions SET user_id=1 WHERE source_id='local-source'")
	if _, err := executionstorage.PlanMySQLMongoProjectExportWithHistory(ctx, reader, myMongoFixtureProject, history); err == nil ||
		!strings.Contains(err.Error(), "conflicting original user mapping") {
		t.Fatalf("accepted conflicting original Insight attribution: %v", err)
	}
	mysqlExecFixture(t, source, "UPDATE insight_executions SET user_id=? WHERE source_id='local-source'", myMongoFixtureUser)
	plan, err := executionstorage.PlanMySQLMongoProjectExportWithHistory(ctx, reader, myMongoFixtureProject, history)
	if err != nil || plan.MRHistoryVersion != 1 || plan.InsightHistoryVersion != 1 || plan.Counts.InsightHistoryRows != 1 ||
		plan.SourceSHA256 == empty.SourceSHA256 {
		t.Fatalf("expected one exact in-project Insight execution: %+v, %v", plan, err)
	}
	if again, err := executionstorage.PlanMySQLMongoProjectExportWithMRHistory(ctx, reader, myMongoFixtureProject); err != nil || again != legacy {
		t.Fatalf("MR-only plan changed after adding Insight evidence: %v", err)
	}

	intent := executionmongo.MySQLMongoProjectMigration{BatchID: "insight-history-offline", ProjectID: myMongoFixtureProject,
		SourceIdentitySHA256: plan.SourceIdentitySHA256, SourceSHA256: plan.SourceSHA256, TargetIdentitySHA256: candidateID}
	mrFlag, insightFlag := "-"+mongoMRHistoryFlag, "-"+mongoInsightHistoryFlag
	body, err := cli.run(ctx, migrationMongoPlanAction, intent, cli.source, mrFlag, insightFlag)
	var cliPlan executionstorage.MySQLMongoProjectExportPlan
	if err != nil || json.Unmarshal(body, &cliPlan) != nil || cliPlan != plan {
		t.Fatalf("CLI plan did not reproduce the historical Insight proof: %v", err)
	}
	mysqlExecFixture(t, source, "SET PERSIST super_read_only = ON")
	t.Cleanup(func() {
		mysqlExecFixture(t, source, "RESET PERSIST IF EXISTS super_read_only")
		mysqlExecFixture(t, source, "SET GLOBAL super_read_only = OFF")
		mysqlExecFixture(t, source, "SET GLOBAL read_only = OFF")
	})
	if body, err := cli.run(ctx, migrationMongoStageAction, intent, cli.source, mrFlag); err == nil ||
		!strings.Contains(err.Error(), "source digest changed") || len(body) != 0 {
		t.Fatalf("MR-only staging accepted the Insight-qualified digest: %v", err)
	}
	body, err = cli.run(ctx, migrationMongoStageAction, intent, cli.source, mrFlag, insightFlag)
	var receipt executionmongo.MySQLMongoProjectReceipt
	if err != nil || json.Unmarshal(body, &receipt) != nil || receipt.InsightHistoryVersion != 1 || receipt.InsightHistoryRowCount != 1 ||
		receipt.MRHistoryVersion != 1 || receipt.TargetWriteAuthorized || receipt.SourceSHA256 != plan.SourceSHA256 {
		t.Fatalf("CLI did not stage the exact credential-free Insight proof: %v", err)
	}
	replay, err := cli.run(ctx, migrationMongoStageAction, intent, "", mrFlag, insightFlag)
	if err != nil || !bytes.Equal(body, replay) {
		t.Fatalf("source-free stage replay did not match: %v", err)
	}
	verify, err := cli.run(ctx, migrationMongoVerifyAction, intent, mongoMigrationInvalidFixtureSecret)
	if err != nil || !bytes.Equal(body, verify) {
		t.Fatalf("independent read-only verify did not match: %v", err)
	}
	collection := journal.Collection(myMongoFixtureJournal)
	var archived struct {
		Index int64  `bson:"_id"`
		Data  []byte `bson:"data"`
	}
	if err := collection.FindOne(ctx, bson.D{{Key: "kind", Value: "insight_history_execution"}}).Decode(&archived); err != nil {
		t.Fatal(err)
	}
	for _, marker := range []string{"credential-fixture-marker", hash([]byte("credential-fixture-marker")), "fixture-url-secret", "foreign-source", "foreign-fixture-marker", "unused-mapping"} {
		if bytes.Contains(archived.Data, []byte(marker)) {
			t.Fatalf("journal leaked out-of-scope marker %q", marker)
		}
	}
	if !bytes.Contains(archived.Data, []byte("9007199254741031")) {
		t.Fatal("original exact large user ID was not preserved")
	}
	for _, name := range []string{"execution_insight_executions", "execution_insight_sources"} {
		if count, err := admin.Collection(name).CountDocuments(ctx, bson.D{}); err != nil || count != 0 {
			t.Fatalf("archive published live %s data: %d %v", name, count, err)
		}
	}
	changed := bytes.Replace(archived.Data, []byte("local-source"), []byte("foreign-source"), 1)
	if bytes.Equal(archived.Data, changed) {
		t.Fatal("test fixture has no expected source identity")
	}
	if _, err := collection.UpdateOne(ctx, bson.D{{Key: "_id", Value: archived.Index}}, bson.D{{Key: "$set", Value: bson.D{{Key: "data", Value: changed}}}}); err != nil {
		t.Fatal(err)
	}
	if body, err := cli.run(ctx, migrationMongoVerifyAction, intent, mongoMigrationInvalidFixtureSecret); err == nil ||
		!strings.Contains(err.Error(), "typed source proof differs") || len(body) != 0 {
		t.Fatalf("independent verifier accepted a changed archived Insight source identity: %v", err)
	}
}
