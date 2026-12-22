// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	executionmongo "agentflow/internal/runstore/mongodb"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestMySQLMongoFrozenSourceVerifyFlag(t *testing.T) {
	for _, action := range []string{migrationMongoVerifyAction, migrationMongoStageAction,
		migrationMongoHandoffVerify, string(executionmongo.AuthorizeMySQLMongoHandoff), migrationMongoReversePlan, "status"} {
		t.Run(action, func(t *testing.T) {
			flags := flag.NewFlagSet(action, flag.ContinueOnError)
			opts := registerMySQLMongoMigrationFlags(flags)
			if err := flags.Parse([]string{"-" + mongoVerifyFrozenSourceFlag}); err != nil {
				t.Fatal(err)
			}
			err := validateMySQLMongoCommandFlags(flags, action)
			want := action == migrationMongoVerifyAction
			if !opts.verifyFrozenSource || (err == nil) != want {
				t.Fatalf("flag accepted on %s = %v, want %v", action, err == nil, want)
			}
		})
	}
}

func TestMySQLMongoFrozenSourceReplayOffline(t *testing.T) {
	mode := os.Getenv("MANTIS_EXECUTION_TEST_MYSQL_MONGODB_FROZEN_SOURCE_CASE")
	if mode == "" {
		t.Skip("requires a fresh authenticated two-store fixture for each of legacy, empty, and populated")
	}
	if mode != "legacy" && mode != "empty" && mode != "populated" {
		t.Fatal("use legacy, empty, or populated with a fresh fixture")
	}
	ctx := t.Context()
	source, reader, admin, journal, candidateID, cli := prepareMySQLMongoHistoryOffline(t)
	history := executionstorage.MySQLMongoOfflineHistory{}
	var stageFlags []string
	if mode != "legacy" {
		history.MR, history.Insight = true, true
		stageFlags = []string{"-" + mongoMRHistoryFlag, "-" + mongoInsightHistoryFlag}
	}
	if mode == "populated" {
		history.IssueRoster = true
		stageFlags = append(stageFlags, "-"+mongoIssueRosterFlag)
		// The shared seed uses a legacy placeholder for the linked Issue.
		mysqlExecFixture(t, source, `UPDATE issues SET payload=JSON_OBJECT('id', id, 'projectId', project_id)
			WHERE id=? AND project_id=?`, myMongoFixtureIssue, myMongoFixtureProject)
		var issueID, projectID, payloadID, payloadProjectID string
		err := reader.QueryRowContext(ctx, `SELECT id, project_id, JSON_UNQUOTE(JSON_EXTRACT(payload,'$.id')),
			JSON_UNQUOTE(JSON_EXTRACT(payload,'$.projectId')) FROM issues WHERE id=?`, myMongoFixtureIssue).
			Scan(&issueID, &projectID, &payloadID, &payloadProjectID)
		if err != nil || issueID != myMongoFixtureIssue || projectID != myMongoFixtureProject ||
			payloadID != issueID || payloadProjectID != projectID {
			t.Fatalf("fixture did not persist the exact original Issue identity and project: %v", err)
		}
		at := time.Date(2026, 10, 3, 9, 8, 7, 654000000, time.UTC)
		sourceDef := domain.InsightSource{ID: "frozen-insight-source", ProjectID: myMongoFixtureProject, ExpiresAt: at.Add(time.Hour)}
		execution := domain.InsightExecution{ID: "frozen-record", ExternalExecutionID: "frozen-execution", Type: "workflow_execution",
			Workflow: domain.InsightWorkflow{ID: "fixture", Name: "Fixture"}, StartedAt: at.Add(-time.Minute),
			FinishedAt: at, Status: "succeeded", Usage: []domain.InsightUsage{{Provider: "fixture", Model: "fixture", InputTokens: 23, CostStatus: "unknown"}}}
		payload, err := json.Marshal(execution)
		if err != nil {
			t.Fatal(err)
		}
		definition, err := json.Marshal(sourceDef)
		if err != nil {
			t.Fatal(err)
		}
		hash := func(value []byte) string { return fmt.Sprintf("%x", sha256.Sum256(value)) }
		mysqlExecFixture(t, source, "INSERT INTO insight_sources (id,project_id,token_hash,payload,expires_at) VALUES (?,?,?,?,?)",
			sourceDef.ID, sourceDef.ProjectID, hash([]byte("disposable-frozen-source-fixture")), definition, sourceDef.ExpiresAt)
		mysqlExecFixture(t, source, `INSERT INTO insight_executions
			(id,execution_key,source_id,project_id,user_id,payload,content_hash,finished_at,received_at) VALUES (?,?,?,?,?,?,?,?,?)`,
			hash([]byte(sourceDef.ID+"\x00"+execution.ID)), hash([]byte(sourceDef.ID+"\x00"+execution.ExternalExecutionID)),
			sourceDef.ID, sourceDef.ProjectID, 0, payload, hash(payload), at, at.Add(time.Second))
	}
	plan, err := executionstorage.PlanMySQLMongoProjectExportWithHistory(ctx, reader, myMongoFixtureProject, history)
	if err != nil {
		t.Fatal(err)
	}
	intent := executionmongo.MySQLMongoProjectMigration{BatchID: "frozen-source-replay", ProjectID: plan.ProjectID,
		SourceIdentitySHA256: plan.SourceIdentitySHA256, SourceSHA256: plan.SourceSHA256, TargetIdentitySHA256: candidateID}
	pin := func() { mysqlExecFixture(t, source, "SET PERSIST super_read_only = ON") }
	unpin := func() {
		mysqlExecFixture(t, source, "RESET PERSIST IF EXISTS super_read_only")
		mysqlExecFixture(t, source, "SET GLOBAL super_read_only = OFF")
		mysqlExecFixture(t, source, "SET GLOBAL read_only = OFF")
	}
	t.Cleanup(unpin)
	pin()
	stageRaw, err := cli.run(ctx, migrationMongoStageAction, intent, cli.source, stageFlags...)
	var stage executionmongo.MySQLMongoProjectReceipt
	if err != nil || json.Unmarshal(stageRaw, &stage) != nil {
		t.Fatalf("stage exact frozen source: %v", err)
	}
	wantInsightRows := 0
	if mode == "populated" {
		wantInsightRows = 1
	}
	if (stage.InsightHistoryVersion != 0) != history.Insight || (stage.MRHistoryVersion != 0) != history.MR ||
		(stage.IssueRosterVersion != 0) != history.IssueRoster || stage.InsightHistoryRowCount != wantInsightRows {
		t.Fatalf("fixture produced wrong stage coverage: %+v", stage)
	}
	if mode == "populated" {
		var roster struct {
			Data []byte `bson:"data"`
		}
		err := journal.Collection(myMongoFixtureJournal).FindOne(ctx,
			bson.M{"kind": "issue_roster_address", "source_id": myMongoFixtureIssue}).Decode(&roster)
		want, marshalErr := json.Marshal([]string{myMongoFixtureProject})
		if err != nil || marshalErr != nil || stage.IssueRosterVersion != executionstorage.MySQLMongoIssueRosterVersion ||
			stage.IssueRosterRowCount != 1 || !bytes.Equal(roster.Data, want) {
			t.Fatalf("stage did not preserve the exact original Issue roster address: %v", err)
		}
	}

	verifyFlag := "-" + mongoVerifyFrozenSourceFlag
	assertOrdinaryVerify := func() {
		t.Helper()
		plain, err := cli.run(ctx, migrationMongoVerifyAction, intent, mongoMigrationInvalidFixtureSecret)
		if err != nil || !bytes.Equal(plain, stageRaw) {
			t.Fatalf("default independent verify changed its source-free stage receipt: %v", err)
		}
	}
	assertOrdinaryVerify()
	replay, err := cli.run(ctx, migrationMongoVerifyAction, intent, cli.source, verifyFlag)
	var report executionmongo.MySQLMongoFrozenSourceVerification
	if err != nil || json.Unmarshal(replay, &report) != nil ||
		report.Kind != "mysql-mongodb-frozen-source-verification" || report.Version != 1 ||
		report.Stage != stage || report.TargetWriteAuthorized {
		t.Fatalf("expected distinct read-only diagnostic for the exact original stage: %+v %v", report, err)
	}
	repeated, err := cli.run(ctx, migrationMongoVerifyAction, intent, cli.source, verifyFlag)
	if err != nil || !bytes.Equal(replay, repeated) {
		t.Fatalf("frozen source verification did not replay exactly: %v", err)
	}

	reject := func(request executionmongo.MySQLMongoProjectMigration, dsn, want string) {
		t.Helper()
		got, err := cli.run(ctx, migrationMongoVerifyAction, request, dsn, verifyFlag)
		if err == nil || !strings.Contains(err.Error(), want) || len(got) != 0 {
			t.Fatalf("expected %q without a diagnostic receipt, got %v", want, err)
		}
	}
	wrong := intent
	wrong.BatchID += "-wrong"
	reject(wrong, mongoMigrationInvalidFixtureSecret, "conflicts with the exact candidate or source batch")
	setMongoField := func(collection, id, field string, value any) {
		t.Helper()
		result, err := admin.Collection(collection).UpdateOne(ctx, bson.M{"_id": id}, bson.M{"$set": bson.M{field: value}})
		if err != nil || result.MatchedCount != 1 {
			t.Fatalf("could not change isolated fixture field %s: %v", field, err)
		}
	}
	setMongoField(mongoHandoffFixtureFence, "candidate", "candidate_identity_sha256", strings.Repeat("b", 64))
	reject(intent, mongoMigrationInvalidFixtureSecret, "exact preinstalled execution runtime fence")
	setMongoField(mongoHandoffFixtureFence, "candidate", "candidate_identity_sha256", candidateID)

	ledger := journal.Collection(myMongoFixtureJournal)
	setCoverage := func(field string, value int) {
		t.Helper()
		result, err := ledger.UpdateOne(ctx, bson.M{"_id": "stage"}, bson.M{"$set": bson.M{field: value}})
		if err != nil || result.MatchedCount != 1 {
			t.Fatalf("could not change isolated journal field %s: %v", field, err)
		}
	}
	setCoverage("insight_history_version", 77)
	reject(intent, mongoMigrationInvalidFixtureSecret, "invalid MongoDB migration Insight history coverage")
	setCoverage("insight_history_version", stage.InsightHistoryVersion)
	setCoverage("insight_history_row_count", stage.InsightHistoryRowCount+1)
	reject(intent, mongoMigrationInvalidFixtureSecret, "Insight history")
	setCoverage("insight_history_row_count", stage.InsightHistoryRowCount)

	mysqlExecFixture(t, source, "RESET PERSIST IF EXISTS super_read_only")
	reject(intent, cli.source, "requires persisted MySQL super_read_only")
	unpin()
	reject(intent, cli.source, "requires MySQL super_read_only")
	if mode == "populated" {
		mysqlExecFixture(t, source, "DELETE FROM insight_executions WHERE source_id = 'frozen-insight-source'")
		pin()
		reject(intent, cli.source, "source digest changed since the offline project plan")
	}
	assertOrdinaryVerify()
}
