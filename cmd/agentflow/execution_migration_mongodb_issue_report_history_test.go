// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"strings"
	"testing"
	"time"

	"agentflow/internal/executionstorage"
	executionmongo "agentflow/internal/runstore/mongodb"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestMySQLMongoIssueReportHistoryFlag(t *testing.T) {
	for _, action := range []string{migrationMongoPlanAction, migrationMongoStageAction, migrationMongoVerifyAction, migrationMongoIdentityAction} {
		t.Run(action, func(t *testing.T) {
			flags := flag.NewFlagSet(action, flag.ContinueOnError)
			settings := registerMySQLMongoMigrationFlags(flags)
			if err := flags.Parse([]string{"-" + mongoIssueReportHistoryFlag}); err != nil {
				t.Fatal(err)
			}
			want := action == migrationMongoPlanAction || action == migrationMongoStageAction
			if err := validateMySQLMongoCommandFlags(flags, action); (err == nil) != want || !settings.offlineHistory().IssueReportHistory {
				t.Fatalf("unexpected Issue report history flag validation for %s: %v", action, err)
			}
		})
	}
}

func TestMySQLMongoIssueReportHistoryArchiveOffline(t *testing.T) {
	ctx := t.Context()
	source, reader, _, journal, candidateID, cli := prepareMySQLMongoHistoryOffline(t)
	const unlinkedID = "unlinked-frozen-issue-report"
	const completedAt = "2026-10-03T09:08:07.654Z"
	mysqlExecFixture(t, source, `UPDATE issues SET payload=JSON_OBJECT('id', id, 'projectId', project_id) WHERE id=?`, myMongoFixtureIssue)
	mysqlExecFixture(t, source, `INSERT INTO issues (id,project_id,payload)
		VALUES (?,?,JSON_OBJECT('id', ?, 'projectId', ?, 'status', 'done', 'closeSource', 'manual',
		'completedAt', ?, 'title', 'private-fixture-title', 'operations',
		JSON_ARRAY(JSON_OBJECT('action','close','at', ?, 'detail', 'private-fixture-detail'))))`,
		unlinkedID, myMongoFixtureProject, unlinkedID, myMongoFixtureProject, completedAt, completedAt)
	mysqlExecFixture(t, source, `INSERT INTO issues (id,project_id,payload) VALUES (?,?,JSON_OBJECT('id', ?, 'projectId', ?))`,
		"foreign-report-issue", "foreign-project", "foreign-report-issue", "foreign-project")
	planFor := func(history executionstorage.MySQLMongoOfflineHistory) executionstorage.MySQLMongoProjectExportPlan {
		t.Helper()
		plan, err := executionstorage.PlanMySQLMongoProjectExportWithHistory(ctx, reader, myMongoFixtureProject, history)
		if err != nil {
			t.Fatal(err)
		}
		return plan
	}
	v1 := executionstorage.MySQLMongoOfflineHistory{IssueRoster: true}
	v2 := executionstorage.MySQLMongoOfflineHistory{IssueReportHistory: true}
	addressPlan, plan := planFor(v1), planFor(v2)
	if plan.IssueRosterVersion != executionstorage.MySQLMongoIssueReportHistoryVersion || plan.Counts.IssueRosterRows != 2 ||
		addressPlan.IssueRosterVersion != executionstorage.MySQLMongoIssueRosterVersion || plan.SourceSHA256 == addressPlan.SourceSHA256 {
		t.Fatalf("different Issue archive versions did not produce distinct exact proofs: %+v %+v", addressPlan, plan)
	}
	intent := executionmongo.MySQLMongoProjectMigration{
		BatchID: "issue-report-history-offline", ProjectID: plan.ProjectID, SourceIdentitySHA256: plan.SourceIdentitySHA256,
		SourceSHA256: plan.SourceSHA256, TargetIdentitySHA256: candidateID,
	}
	issueReportFlag := "-" + mongoIssueReportHistoryFlag
	planRaw, err := cli.run(ctx, migrationMongoPlanAction, intent, cli.source, issueReportFlag)
	var cliPlan executionstorage.MySQLMongoProjectExportPlan
	if err != nil || json.Unmarshal(planRaw, &cliPlan) != nil || cliPlan != plan {
		t.Fatalf("CLI did not reproduce approved report plan: %v", err)
	}
	pin := func() { mysqlExecFixture(t, source, "SET PERSIST super_read_only = ON") }
	unpin := func() {
		mysqlExecFixture(t, source, "RESET PERSIST IF EXISTS super_read_only")
		mysqlExecFixture(t, source, "SET GLOBAL super_read_only = OFF")
		mysqlExecFixture(t, source, "SET GLOBAL read_only = OFF")
	}
	t.Cleanup(unpin)
	pin()
	stageRaw, err := cli.run(ctx, migrationMongoStageAction, intent, cli.source, issueReportFlag)
	var stage executionmongo.MySQLMongoProjectReceipt
	if err != nil || json.Unmarshal(stageRaw, &stage) != nil || stage.IssueRosterVersion != plan.IssueRosterVersion ||
		stage.IssueRosterRowCount != 2 || stage.SourceSHA256 != plan.SourceSHA256 || stage.TargetWriteAuthorized {
		t.Fatalf("stage did not preserve frozen v2 receipt: %+v %v", stage, err)
	}
	if replay, err := cli.run(ctx, migrationMongoStageAction, intent, "", issueReportFlag); err != nil || !bytes.Equal(replay, stageRaw) {
		t.Fatalf("source-free v2 stage replay changed its receipt: %v", err)
	}
	var stored struct {
		Data []byte `bson:"data"`
	}
	err = journal.Collection(myMongoFixtureJournal).FindOne(ctx, bson.M{"kind": "issue_report_evidence", "source_id": unlinkedID}).Decode(&stored)
	var data []executionstorage.MySQLMongoHistoricalIssueReport
	if err != nil || bytes.Contains(stored.Data, []byte("private-fixture-")) || json.Unmarshal(stored.Data, &data) != nil || len(data) != 1 ||
		data[0].ID != unlinkedID || data[0].ProjectID != myMongoFixtureProject || data[0].CloseSource != "manual" ||
		data[0].CompletedAt.Format(time.RFC3339Nano) != completedAt || len(data[0].Operations) != 1 || data[0].Operations[0].Action != "close" {
		t.Fatalf("frozen stage omitted unlinked Issue facts or exposed private content: %v", err)
	}
	verifyFlag := "-" + mongoVerifyFrozenSourceFlag
	verified, err := cli.run(ctx, migrationMongoVerifyAction, intent, cli.source, verifyFlag)
	var verification executionmongo.MySQLMongoFrozenSourceVerification
	if err != nil || json.Unmarshal(verified, &verification) != nil || verification.Stage != stage {
		t.Fatalf("independent source verification did not replay v2 exactly: %v", err)
	}
	unpin()
	mysqlExecFixture(t, source, `UPDATE issues SET payload=JSON_SET(payload,'$.status','in_progress') WHERE id=?`, unlinkedID)
	if planFor(v1) != addressPlan || planFor(v2).SourceSHA256 == plan.SourceSHA256 {
		t.Fatal("lifecycle mutation changed the address proof or was not reflected in the v2 digest")
	}
	pin()
	if reply, err := cli.run(ctx, migrationMongoVerifyAction, intent, cli.source, verifyFlag); err == nil ||
		!strings.Contains(err.Error(), "source digest changed since the offline project plan") || len(reply) != 0 {
		t.Fatalf("frozen replay accepted changed Issue report facts: %v", err)
	}
	if independent, err := cli.run(ctx, migrationMongoVerifyAction, intent, mongoMigrationInvalidFixtureSecret); err != nil || !bytes.Equal(independent, stageRaw) {
		t.Fatalf("native candidate's archived receipt changed after source mutation: %v", err)
	}
}
