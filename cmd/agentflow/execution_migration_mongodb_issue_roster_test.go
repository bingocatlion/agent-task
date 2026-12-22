// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"bytes"
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"agentflow/internal/executionstorage"
	executionmongo "agentflow/internal/runstore/mongodb"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestMySQLMongoIssueRosterArchiveOffline(t *testing.T) {
	ctx := t.Context()
	source, reader, _, journal, candidateID, cli := prepareMySQLMongoHistoryOffline(t)
	history := executionstorage.MySQLMongoOfflineHistory{MR: true, Insight: true, IssueRoster: true}
	projectID := myMongoFixtureProject
	planFor := func(options executionstorage.MySQLMongoOfflineHistory) (executionstorage.MySQLMongoProjectExportPlan, error) {
		return executionstorage.PlanMySQLMongoProjectExportWithHistory(ctx, reader, projectID, options)
	}
	requireAmbiguousSourceDenied := func() {
		t.Helper()
		if plan, err := planFor(history); err == nil || !strings.Contains(err.Error(), "lacks exact original Issue identity or project ownership") ||
			plan.SourceSHA256 != "" {
			t.Fatalf("ambiguous original Issue identity yielded a source digest: %+v %v", plan, err)
		}
	}
	// The generic fixture uses a legacy placeholder for this linked Issue.
	requireAmbiguousSourceDenied()
	mysqlExecFixture(t, source, `UPDATE issues SET payload=JSON_OBJECT('id', id, 'projectId', project_id) WHERE id=?`, myMongoFixtureIssue)
	mysqlExecFixture(t, source, `INSERT INTO mr_delivery_states (mr_project,mr_iid,issue_id,state)
		VALUES ('example/roster-fixture',1,?,'opened')`, myMongoFixtureIssue)
	previousOptions := executionstorage.MySQLMongoOfflineHistory{MR: true, Insight: true}
	previousPlan, err := planFor(previousOptions)
	if err != nil || previousPlan.Counts.MRHistoryRows != 1 || previousPlan.InsightHistoryVersion == 0 {
		t.Fatalf("cannot produce the predecessor archive: %+v %v", previousPlan, err)
	}

	const rosterOnly = "local-issue-without-run-or-mr"
	const foreignID = "foreign-roster-issue"
	const foreignProject = "unrelated-sql-project"
	for _, row := range []struct{ id, project, title string }{
		{rosterOnly, projectID, "local-title-and-content-marker"},
		{foreignID, foreignProject, "foreign-title-and-content-marker"},
	} {
		mysqlExecFixture(t, source, `INSERT INTO issues (id,project_id,payload) VALUES (?,?,JSON_OBJECT('id', ?, 'projectId', ?, 'title', ?))`,
			row.id, row.project, row.id, row.project, row.title)
	}
	mysqlExecFixture(t, source, `UPDATE issues SET payload=JSON_SET(payload,'$.id',?) WHERE id=?`, foreignID, rosterOnly)
	requireAmbiguousSourceDenied()
	mysqlExecFixture(t, source, `UPDATE issues SET payload=JSON_SET(payload,'$.id',id) WHERE id=?`, rosterOnly)
	mysqlExecFixture(t, source, `UPDATE issues SET payload=JSON_SET(payload,'$.projectId',?) WHERE id=?`, projectID, foreignID)
	requireAmbiguousSourceDenied()
	mysqlExecFixture(t, source, `UPDATE issues SET payload=JSON_SET(payload,'$.projectId',project_id) WHERE id=?`, foreignID)

	plan, err := planFor(history)
	if err != nil || plan.IssueRosterVersion != executionstorage.MySQLMongoIssueRosterVersion || plan.Counts.IssueRosterRows != 2 ||
		plan.SourceSHA256 == previousPlan.SourceSHA256 || plan.Counts.MRHistoryRows != 1 || plan.InsightHistoryVersion != previousPlan.InsightHistoryVersion {
		t.Fatalf("unexpected combined scoped roster plan: %+v %v", plan, err)
	}
	if again, err := planFor(previousOptions); err != nil || again != previousPlan {
		t.Fatalf("opt-out changed the predecessor evidence: %+v %v", again, err)
	}
	intent := executionmongo.MySQLMongoProjectMigration{BatchID: "issue-roster-offline", ProjectID: projectID,
		SourceIdentitySHA256: plan.SourceIdentitySHA256, SourceSHA256: plan.SourceSHA256, TargetIdentitySHA256: candidateID}
	mr, insight, roster := "-"+mongoMRHistoryFlag, "-"+mongoInsightHistoryFlag, "-"+mongoIssueRosterFlag
	body, err := cli.run(ctx, migrationMongoPlanAction, intent, cli.source, mr, insight, roster)
	var cliPlan executionstorage.MySQLMongoProjectExportPlan
	if err != nil || json.Unmarshal(body, &cliPlan) != nil || cliPlan != plan {
		t.Fatalf("CLI plan did not reproduce the roster-qualified proof: %v", err)
	}
	mysqlExecFixture(t, source, "SET PERSIST super_read_only = ON")
	t.Cleanup(func() {
		mysqlExecFixture(t, source, "RESET PERSIST IF EXISTS super_read_only")
		mysqlExecFixture(t, source, "SET GLOBAL super_read_only = OFF")
		mysqlExecFixture(t, source, "SET GLOBAL read_only = OFF")
	})
	if body, err := cli.run(ctx, migrationMongoStageAction, intent, cli.source, mr, insight); err == nil ||
		!strings.Contains(err.Error(), "source digest changed") || len(body) != 0 {
		t.Fatalf("stage omitted the approved roster archive: %v", err)
	}
	body, err = cli.run(ctx, migrationMongoStageAction, intent, cli.source, mr, insight, roster)
	var receipt executionmongo.MySQLMongoProjectReceipt
	if err != nil || json.Unmarshal(body, &receipt) != nil ||
		receipt.IssueRosterVersion != plan.IssueRosterVersion || receipt.IssueRosterRowCount != plan.Counts.IssueRosterRows ||
		receipt.MRHistoryVersion != plan.MRHistoryVersion || receipt.InsightHistoryVersion != plan.InsightHistoryVersion ||
		receipt.SourceSHA256 != plan.SourceSHA256 || receipt.TargetWriteAuthorized {
		t.Fatalf("CLI did not stage the exact scoped address proof: %v", err)
	}
	replay, err := cli.run(ctx, migrationMongoStageAction, intent, "", mr, insight, roster)
	if err != nil || !bytes.Equal(body, replay) {
		t.Fatalf("source-free replay differed: %v", err)
	}
	verify, err := cli.run(ctx, migrationMongoVerifyAction, intent, mongoMigrationInvalidFixtureSecret)
	if err != nil || !bytes.Equal(body, verify) {
		t.Fatalf("independent reader did not verify the exact roster: %v", err)
	}
	collection := journal.Collection(myMongoFixtureJournal)
	cursor, err := collection.Find(ctx, bson.D{{Key: "kind", Value: "issue_roster_address"}})
	if err != nil {
		t.Fatal(err)
	}
	var rows []struct {
		Index int64  `bson:"_id"`
		ID    string `bson:"source_id"`
		Data  []byte `bson:"data"`
	}
	if err := cursor.All(ctx, &rows); err != nil || len(rows) != 2 {
		t.Fatalf("expected both scoped original addresses: %v", err)
	}
	wantCell, err := json.Marshal([]string{projectID})
	if err != nil {
		t.Fatal(err)
	}
	ids := make([]string, 0, len(rows))
	for _, row := range rows {
		if !bytes.Equal(row.Data, wantCell) {
			t.Fatal("journal roster contains unexpected Issue cells or private content")
		}
		ids = append(ids, row.ID)
	}
	slices.Sort(ids)
	if !slices.Equal(ids, []string{rosterOnly, myMongoFixtureIssue}) {
		t.Fatal("journal roster omitted the unlinked Issue or included a different project")
	}
	if _, err := collection.UpdateOne(ctx, bson.D{{Key: "_id", Value: rows[0].Index}},
		bson.D{{Key: "$set", Value: bson.D{{Key: "source_id", Value: foreignID}}}}); err != nil {
		t.Fatal(err)
	}
	if body, err := cli.run(ctx, migrationMongoVerifyAction, intent, mongoMigrationInvalidFixtureSecret); err == nil ||
		!strings.Contains(err.Error(), "typed source proof differs") || len(body) != 0 {
		t.Fatalf("independent reader accepted a modified original Issue address: %v", err)
	}
}
