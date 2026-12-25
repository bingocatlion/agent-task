// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"bytes"
	"encoding/json"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"agentflow/internal/executionstorage"
	executionmongo "agentflow/internal/runstore/mongodb"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestMySQLMongoIssueRosterArchiveOffline(t *testing.T) {
	ctx := t.Context()
	source, reader, mongoAdmin, journal, candidateID, cli := prepareMySQLMongoHistoryOffline(t)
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
	from := time.Date(2026, 10, 3, 15, 59, 59, 999000000, time.UTC)
	to := from.Add(time.Millisecond)
	before := from.Add(-time.Millisecond)
	for _, row := range []struct {
		iid      int
		state    string
		mergedAt *time.Time
	}{
		{1, "merged", &from}, {2, "merged", nil}, {3, "opened", nil},
		{4, "merged", &to}, {5, "merged", &before},
	} {
		mysqlExecFixture(t, source, `INSERT INTO mr_delivery_states
			(mr_project,mr_iid,issue_id,state,merged_at,checked_at,mr_url)
			VALUES ('example/roster-fixture',?,?,?,?,?,'https://example.invalid/private-fixture-url')`,
			row.iid, myMongoFixtureIssue, row.state, row.mergedAt, to)
	}
	previousOptions := executionstorage.MySQLMongoOfflineHistory{MR: true, Insight: true}
	previousPlan, err := planFor(previousOptions)
	if err != nil || previousPlan.Counts.MRHistoryRows != 5 || previousPlan.InsightHistoryVersion == 0 {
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
	mysqlExecFixture(t, source, `INSERT INTO mr_delivery_states (mr_project,mr_iid,issue_id,state,merged_at)
		VALUES ('foreign/repository',1,?,'merged',?)`, foreignID, from)
	mysqlExecFixture(t, source, `UPDATE issues SET payload=JSON_SET(payload,'$.id',?) WHERE id=?`, foreignID, rosterOnly)
	requireAmbiguousSourceDenied()
	mysqlExecFixture(t, source, `UPDATE issues SET payload=JSON_SET(payload,'$.id',id) WHERE id=?`, rosterOnly)
	mysqlExecFixture(t, source, `UPDATE issues SET payload=JSON_SET(payload,'$.projectId',?) WHERE id=?`, projectID, foreignID)
	requireAmbiguousSourceDenied()
	mysqlExecFixture(t, source, `UPDATE issues SET payload=JSON_SET(payload,'$.projectId',project_id) WHERE id=?`, foreignID)

	plan, err := planFor(history)
	if err != nil || plan.IssueRosterVersion != executionstorage.MySQLMongoIssueRosterVersion || plan.Counts.IssueRosterRows != 2 ||
		plan.SourceSHA256 == previousPlan.SourceSHA256 || plan.Counts.MRHistoryRows != 5 || plan.InsightHistoryVersion != previousPlan.InsightHistoryVersion {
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
	native := mongoAdmin.Collection("execution_mr_delivery_states")
	for _, iid := range []int{1, 80} {
		// One row overlaps the archived identity and one is native-only. Neither
		// is evidence from the approved frozen source snapshot.
		if _, err := native.InsertOne(ctx, bson.M{
			"_id": bson.M{"project": "example/roster-fixture", "iid": iid}, "issue_id": myMongoFixtureIssue,
			"state": "merged", "merged_at_ns": from.UnixNano(), "updated_at_ns": to.UnixNano(),
		}); err != nil {
			t.Fatal(err)
		}
	}
	archiveReader, _ := mongoMigrationFixtureClient(t, cli.reader, cli.candidate.Database)
	window := executionmongo.MySQLMongoHistoricalMRWindow{From: from, To: to, Grain: "day", TimeZone: "Asia/Singapore"}
	metrics, err := executionmongo.ReadMySQLMongoHistoricalMRMetrics(ctx, archiveReader, cli.candidate, intent, window)
	wantTrend := []executionmongo.MySQLMongoHistoricalMRMergePoint{
		{Date: "2026-10-03", MergedMRs: 1}, {Date: "2026-10-04", MergedMRs: 1},
	}
	if err != nil || metrics.ProjectID != projectID || metrics.SourceSHA256 != plan.SourceSHA256 || metrics.IssueCount != 2 ||
		metrics.MergedMRs != 2 || metrics.MergedMRsMissingTime != 1 || !slices.Equal(metrics.Trend, wantTrend) {
		t.Fatalf("incorrect verified source-only MR metrics: %+v %v", metrics, err)
	}
	// Invoke the independently linked executable using the read-only
	// candidate endpoint. Historical verification does not open MySQL.
	reportFlag := "-" + mongoHistoricalMRMetricsFlag + "=" + from.Format(time.RFC3339Nano) + "," +
		to.Format(time.RFC3339Nano) + ",day,Asia/Singapore"
	reportRaw, err := cli.run(ctx, migrationMongoVerifyAction, intent, mongoMigrationInvalidFixtureSecret, reportFlag)
	var report mysqlMongoHistoricalMRMetricsReport
	if err != nil || json.Unmarshal(reportRaw, &report) != nil ||
		report.Kind != "mysql-mongodb-historical-mr-metrics" || report.Version != 1 || report.TargetWriteAuthorized ||
		!reflect.DeepEqual(report.Metrics, metrics) || metrics.MergedMRs <= 0 ||
		metrics.Archive.BatchID != intent.BatchID || metrics.Archive.SourceIdentitySHA256 != intent.SourceIdentitySHA256 ||
		metrics.Archive.TargetIdentitySHA256 != intent.TargetIdentitySHA256 || metrics.Archive.MRHistoryRowCount != 5 ||
		metrics.Archive.MRHistoryVersion != receipt.MRHistoryVersion || metrics.Archive.IssueRosterVersion != receipt.IssueRosterVersion ||
		metrics.Archive.IssueRosterRowCount != 2 {
		t.Fatalf("CLI historical MR report differs from the verified reader snapshot: %+v %v", report, err)
	}
	if bytes.Contains(reportRaw, []byte("private-fixture-url")) || bytes.Contains(reportRaw, []byte("foreign/repository")) {
		t.Fatal("historical MR report disclosed raw MR attribution")
	}
	if replay, err := cli.run(ctx, migrationMongoVerifyAction, intent, mongoMigrationInvalidFixtureSecret, reportFlag); err != nil ||
		!bytes.Equal(replay, reportRaw) {
		t.Fatalf("historical MR report did not replay byte-for-byte: %v", err)
	}
	if plain, err := cli.run(ctx, migrationMongoVerifyAction, intent, mongoMigrationInvalidFixtureSecret); err != nil ||
		!bytes.Equal(plain, verify) || !bytes.Equal(plain, body) {
		t.Fatalf("ordinary verification changed its original stdout: %v", err)
	}
	frozen, err := cli.run(ctx, migrationMongoVerifyAction, intent, cli.source, "-"+mongoVerifyFrozenSourceFlag)
	var frozenReport executionmongo.MySQLMongoFrozenSourceVerification
	if err != nil || json.Unmarshal(frozen, &frozenReport) != nil || frozenReport.Kind != "mysql-mongodb-frozen-source-verification" ||
		frozenReport.Version != 1 || frozenReport.Stage != receipt || frozenReport.TargetWriteAuthorized {
		t.Fatalf("frozen-source replay changed its verification format: %+v %v", frozenReport, err)
	}

	rejectCLI := func(action string, intent executionmongo.MySQLMongoProjectMigration, want string, args ...string) {
		t.Helper()
		got, err := cli.run(ctx, action, intent, mongoMigrationInvalidFixtureSecret, args...)
		if err == nil || !strings.Contains(err.Error(), want) || len(got) != 0 {
			t.Fatalf("expected %q without a receipt, got %v", want, err)
		}
	}
	rejectCLI(migrationMongoVerifyAction, intent, "cannot be used with", reportFlag, "-"+mongoVerifyFrozenSourceFlag)
	rejectCLI(migrationMongoStageAction, intent, "cannot be used with", reportFlag)
	wrongReader := *cli
	wrongReader.reader = cli.stager
	if got, err := wrongReader.run(ctx, migrationMongoVerifyAction, intent, mongoMigrationInvalidFixtureSecret, reportFlag); err == nil ||
		!strings.Contains(err.Error(), "exact dedicated operation login") || len(got) != 0 {
		t.Fatalf("historical MR report accepted the staging login as the reader: %v", err)
	}
	rejectCLI(migrationMongoVerifyAction, intent, "must be at or before", "-"+mongoHistoricalMRMetricsFlag+"="+to.Format(time.RFC3339Nano)+
		","+from.Format(time.RFC3339Nano)+",day,UTC")
	rejectCLI(migrationMongoVerifyAction, intent, "GRAIN", "-"+mongoHistoricalMRMetricsFlag+"="+from.Format(time.RFC3339Nano)+
		","+to.Format(time.RFC3339Nano)+",hour,UTC")
	rejectCLI(migrationMongoVerifyAction, intent, "TIMEZONE", "-"+mongoHistoricalMRMetricsFlag+"="+from.Format(time.RFC3339Nano)+
		","+to.Format(time.RFC3339Nano)+",day,Local")
	fence := mongoAdmin.Collection(mongoHandoffFixtureFence)
	setFenceIdentity := func(value string) {
		t.Helper()
		result, err := fence.UpdateOne(ctx, bson.M{"_id": "candidate"}, bson.M{"$set": bson.M{"candidate_identity_sha256": value}})
		if err != nil || result.MatchedCount != 1 {
			t.Fatalf("could not modify isolated candidate fence: %v", err)
		}
	}
	setFenceIdentity(strings.Repeat("b", 64))
	rejectCLI(migrationMongoVerifyAction, intent, "exact preinstalled execution runtime fence", reportFlag)
	setFenceIdentity(candidateID)

	wrong := intent
	wrong.SourceSHA256 = strings.Repeat("f", 64)
	rejectCLI(migrationMongoVerifyAction, wrong, "conflicts with the exact candidate or source batch", reportFlag)
	if changed, err := executionmongo.ReadMySQLMongoHistoricalMRMetrics(ctx, archiveReader, cli.candidate, wrong, window); err == nil ||
		changed.ProjectID != "" || changed.Trend != nil {
		t.Fatalf("unapproved source receipt yielded a historical projection: %+v %v", changed, err)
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
	rejectCLI(migrationMongoVerifyAction, intent, "typed source proof differs", reportFlag)
	if changed, err := executionmongo.ReadMySQLMongoHistoricalMRMetrics(ctx, archiveReader, cli.candidate, intent, window); err == nil ||
		changed.ProjectID != "" || changed.Trend != nil {
		t.Fatalf("changed source proof yielded a historical projection: %+v %v", changed, err)
	}
}
