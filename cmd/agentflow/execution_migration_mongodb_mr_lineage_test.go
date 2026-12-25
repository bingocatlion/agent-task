// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"strings"
	"testing"

	"agentflow/internal/executionstorage"
	executionmongo "agentflow/internal/runstore/mongodb"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// These cases each need a fresh authenticated dual-store fixture.
func TestMySQLMongoMRLineageArchiveOffline(t *testing.T) {
	testMySQLMongoMRLineageArchiveOffline(t, true)
}

func TestMySQLMongoEmptyMRLineageArchiveOffline(t *testing.T) {
	testMySQLMongoMRLineageArchiveOffline(t, false)
}

func testMySQLMongoMRLineageArchiveOffline(t *testing.T, populate bool) {
	t.Helper()
	ctx := t.Context()
	source, reader, admin, _, candidateID, cli := prepareMySQLMongoHistoryOffline(t)
	const foreignProject = "unrelated-sql-project"
	const localRepository = "source-local-repository"
	const foreignRepository = "source-foreign-repository"
	const mrKey = "gitlab:reviews.example.test/team/repository"
	const from = "2026-10-03T00:00:00Z"
	const to = "2026-10-04T00:00:00Z"
	var expectedCount int
	if populate {
		seedMySQLMongoMRLineage(t, source, foreignProject, localRepository, foreignRepository, mrKey)
		expectedCount = 4
	} else {
		mysqlExecFixture(t, source, `UPDATE issues SET payload=JSON_OBJECT('id',id,'projectId',project_id) WHERE id=?`, myMongoFixtureIssue)
	}
	projectID := myMongoFixtureProject
	legacy, err := executionstorage.PlanMySQLMongoProjectExportWithHistory(ctx, reader, projectID,
		executionstorage.MySQLMongoOfflineHistory{MR: true, IssueRoster: true})
	if err != nil || legacy.MRHistoryVersion != executionstorage.MySQLMongoMRHistoryVersion {
		t.Fatalf("cannot plan predecessor MR archive: %+v %v", legacy, err)
	}
	history := executionstorage.MySQLMongoOfflineHistory{MRLineage: true, IssueRoster: true}
	plan, err := executionstorage.PlanMySQLMongoProjectExportWithHistory(ctx, reader, projectID, history)
	if err != nil || plan.MRHistoryVersion != executionstorage.MySQLMongoMRLineageVersion || plan.Counts.MRHistoryRows != expectedCount ||
		plan.SourceSHA256 == legacy.SourceSHA256 || plan.Counts != legacy.Counts {
		t.Fatalf("cannot plan exact MR lineage archive: %+v %v", plan, err)
	}
	intent := executionmongo.MySQLMongoProjectMigration{BatchID: "mr-lineage-offline", ProjectID: projectID,
		SourceIdentitySHA256: plan.SourceIdentitySHA256, SourceSHA256: plan.SourceSHA256, TargetIdentitySHA256: candidateID}
	lineageFlag, rosterFlag := "-"+mongoMRLineageFlag, "-"+mongoIssueRosterFlag
	frozenFlag := "-" + mongoVerifyFrozenSourceFlag
	body, err := cli.run(ctx, migrationMongoPlanAction, intent, cli.source, lineageFlag, rosterFlag)
	var printedPlan executionstorage.MySQLMongoProjectExportPlan
	if err != nil || json.Unmarshal(body, &printedPlan) != nil || printedPlan != plan {
		t.Fatalf("CLI plan did not reproduce the lineage-qualified source: %v", err)
	}
	mysqlExecFixture(t, source, "SET PERSIST super_read_only = ON")
	thaw := func() {
		mysqlExecFixture(t, source, "RESET PERSIST IF EXISTS super_read_only")
		mysqlExecFixture(t, source, "SET GLOBAL super_read_only = OFF")
		mysqlExecFixture(t, source, "SET GLOBAL read_only = OFF")
	}
	t.Cleanup(thaw)
	if out, err := cli.run(ctx, migrationMongoStageAction, intent, cli.source, "-"+mongoMRHistoryFlag, rosterFlag); err == nil ||
		!strings.Contains(err.Error(), "source digest changed") || len(out) != 0 {
		t.Fatalf("v1 staging accepted the v2 approved digest: %v", err)
	}
	staged, err := cli.run(ctx, migrationMongoStageAction, intent, cli.source, lineageFlag, rosterFlag)
	var receipt executionmongo.MySQLMongoProjectReceipt
	if err != nil || json.Unmarshal(staged, &receipt) != nil || receipt.SourceSHA256 != plan.SourceSHA256 ||
		receipt.MRHistoryVersion != plan.MRHistoryVersion || receipt.MRHistoryRowCount != expectedCount || receipt.TargetWriteAuthorized {
		t.Fatalf("CLI did not stage approved MR lineage: %+v %v", receipt, err)
	}
	if out, err := cli.run(ctx, migrationMongoStageAction, intent, "", lineageFlag, rosterFlag); err != nil || !bytes.Equal(out, staged) {
		t.Fatalf("lineage stage replay changed the original receipt: %v", err)
	}
	if populate {
		// A candidate observation with a colliding hosted key has different
		// issue, repository, and run authority from the archived SQL row.
		if _, err := admin.Collection("execution_mr_delivery_states").InsertOne(ctx, bson.D{
			{Key: "_id", Value: bson.D{{Key: "project", Value: mrKey}, {Key: "iid", Value: 1}}},
			{Key: "registration_project", Value: foreignProject}, {Key: "issue_id", Value: "native-foreign-issue"},
			{Key: "registration_repository", Value: foreignRepository}, {Key: "registration_run", Value: "native-foreign-run"},
			{Key: "state", Value: "merged"}, {Key: "merged_at_ns", Value: int64(1791000000000000000)},
		}); err != nil {
			t.Fatal(err)
		}
	}
	if out, err := cli.run(ctx, migrationMongoVerifyAction, intent, mongoMigrationInvalidFixtureSecret); err != nil || !bytes.Equal(out, staged) {
		t.Fatalf("dedicated reader did not return the exact original receipt: %v", err)
	}
	frozen, err := cli.run(ctx, migrationMongoVerifyAction, intent, cli.source, frozenFlag)
	var replay executionmongo.MySQLMongoFrozenSourceVerification
	if err != nil || json.Unmarshal(frozen, &replay) != nil || replay.Stage != receipt || replay.TargetWriteAuthorized {
		t.Fatalf("offline reader could not replay the same v2 source under the freeze: %+v %v", replay, err)
	}
	wrongReader := *cli
	wrongReader.reader = cli.stager
	if out, err := wrongReader.run(ctx, migrationMongoVerifyAction, intent, cli.source, frozenFlag); err == nil ||
		!strings.Contains(err.Error(), "exact dedicated operation login") || len(out) != 0 {
		t.Fatalf("stager was accepted instead of independent reader: %v", err)
	}

	journal := readMySQLMongoMRLineageProof(t, cli)
	archive, err := executionstorage.ReadMySQLMongoProjectHistory(executionstorage.MySQLMongoHistoryProof{
		ProjectID: projectID, ProjectVersion: receipt.Version, SourceSHA256: receipt.SourceSHA256,
		MRVersion: receipt.MRHistoryVersion, MRRowCount: receipt.MRHistoryRowCount,
		IssueRosterVersion: receipt.IssueRosterVersion, IssueRosterRowCount: receipt.IssueRosterRowCount,
	}, journal)
	if err != nil || len(archive.MR) != expectedCount || archive.MRVersion != plan.MRHistoryVersion {
		t.Fatalf("readback lost typed MR lineage: %+v %v", archive, err)
	}
	metricsFlag := "-" + mongoHistoricalMRMetricsFlag + "=" + from + "," + to + ",day,UTC"
	out, err := cli.run(ctx, migrationMongoVerifyAction, intent, mongoMigrationInvalidFixtureSecret, metricsFlag)
	var metrics mysqlMongoHistoricalMRMetricsReport
	if err != nil || json.Unmarshal(out, &metrics) != nil || metrics.Metrics.MergedMRs != 0 ||
		metrics.Metrics.Archive.MRHistoryVersion != plan.MRHistoryVersion ||
		metrics.Metrics.Archive.MRHistoryRowCount != expectedCount {
		t.Fatalf("v2 lineage changed the source-only historical MR metrics: %+v %v", metrics, err)
	}
	if !populate {
		return
	}

	wantEvidence := map[int64]executionstorage.MySQLMongoMRSourceLineage{
		1: {RepositoryEvidence: "source-project-issue-repository-reference", RepositoryID: localRepository,
			Provider: "gitlab", Host: "reviews.example.test", RemoteRepository: "team/repository"},
		2: {RepositoryEvidence: "repository-not-verified-in-source-project",
			Provider: "gitlab", Host: "reviews.example.test", RemoteRepository: "team/repository"},
		3: {RepositoryEvidence: "ambiguous-explicit-issue-reference",
			Provider: "gitlab", Host: "reviews.example.test", RemoteRepository: "team/repository"},
		4: {RepositoryEvidence: "missing-explicit-issue-reference"},
	}
	for _, row := range archive.MR {
		if row.ProjectID != projectID || row.IssueID != myMongoFixtureIssue || row.Lineage == nil || *row.Lineage != wantEvidence[row.MRIID] {
			t.Fatalf("unexpected original MR lineage: %+v", row)
		}
	}
	for _, row := range journal {
		for _, excluded := range []string{"native-foreign-run", foreignRepository, "foreign-review", "private-issue-reference"} {
			if bytes.Contains(row.Encoded, []byte(excluded)) {
				t.Fatalf("typed source proof collected unrelated data for %s", row.Kind)
			}
		}
	}
	// Move the repository while leaving the raw MR ledger and Issue link
	// unchanged. The original source-only v1 digest still replays, but the
	// lineage digest cannot be reproduced using this stale binding.
	thaw()
	mysqlExecFixture(t, source, `UPDATE repositories SET project_id=?, payload=JSON_SET(payload,'$.projectId',?) WHERE id=?`,
		foreignProject, foreignProject, localRepository)
	legacyAfter, err := executionstorage.PlanMySQLMongoProjectExportWithHistory(ctx, reader, projectID,
		executionstorage.MySQLMongoOfflineHistory{MR: true, IssueRoster: true})
	if err != nil || legacyAfter != legacy {
		t.Fatalf("repository ownership changed the original v1 ledger proof: %+v %v", legacyAfter, err)
	}
	mysqlExecFixture(t, source, "SET PERSIST super_read_only = ON")
	if out, err := cli.run(ctx, migrationMongoVerifyAction, intent, cli.source, frozenFlag); err == nil ||
		!strings.Contains(err.Error(), "source digest changed") || len(out) != 0 {
		t.Fatalf("frozen replay accepted stale source repository ownership: %v", err)
	}
}

func seedMySQLMongoMRLineage(t *testing.T, source *sql.DB, foreignProject, localRepository, foreignRepository, key string) {
	t.Helper()
	mysqlExecFixture(t, source, `INSERT INTO repositories (id,project_id,payload) VALUES
		(?,?,JSON_OBJECT('id',?,'projectId',?)), (?,?,JSON_OBJECT('id',?,'projectId',?))`,
		localRepository, myMongoFixtureProject, localRepository, myMongoFixtureProject,
		foreignRepository, foreignProject, foreignRepository, foreignProject)
	mysqlExecFixture(t, source, `UPDATE issues SET payload=JSON_OBJECT('id',id,'projectId',project_id,
		'deliveryMrUrl','https://fixture.example.test/legacy/repository/-/merge_requests/4',
		'deliveryMrs',JSON_ARRAY(
			JSON_OBJECT('project',?,'iid',1,'repositoryId',?,'url','https://fixture.example.test/private-issue-reference'),
			JSON_OBJECT('project',?,'iid',2,'repositoryId',?),
			JSON_OBJECT('project',?,'iid',3,'repositoryId',?),
			JSON_OBJECT('project',?,'iid',3,'repositoryId',?),
			JSON_OBJECT('project','LEGACY/repository','iid',4,'repositoryId',?)))
		WHERE id=?`, key, localRepository, key, foreignRepository, key, localRepository, key, foreignRepository,
		localRepository, myMongoFixtureIssue)
	mysqlExecFixture(t, source, `INSERT INTO issues (id,project_id,payload)
		VALUES ('foreign-lineage-issue',?,JSON_OBJECT('id','foreign-lineage-issue','projectId',?))`, foreignProject, foreignProject)
	mysqlExecFixture(t, source, `INSERT INTO mr_delivery_states (mr_project,mr_iid,issue_id,state) VALUES
		(?,1,?,'opened'), (?,2,?,'opened'), (?,3,?,'opened'), ('legacy/repository',4,?,'opened'),
		('foreign-review',1,'foreign-lineage-issue','merged')`,
		key, myMongoFixtureIssue, key, myMongoFixtureIssue, key, myMongoFixtureIssue, myMongoFixtureIssue)
}

func readMySQLMongoMRLineageProof(t *testing.T, cli *mysqlMongoMigrationFixtureCLI) []executionstorage.MySQLMongoProofRow {
	t.Helper()
	ctx := t.Context()
	reader, _ := mongoMigrationFixtureClient(t, cli.reader, cli.candidate.Database)
	journal := reader.Client().Database(cli.candidate.JournalDatabase).Collection(myMongoFixtureJournal)
	cursor, err := journal.Find(ctx, bson.D{{Key: "_id", Value: bson.D{{Key: "$type", Value: "long"}}}},
		options.Find().SetSort(bson.D{{Key: "_id", Value: 1}}))
	if err != nil {
		t.Fatal(err)
	}
	var records []struct {
		Kind string `bson:"kind"`
		ID   string `bson:"source_id"`
		Data []byte `bson:"data"`
	}
	if err := cursor.All(ctx, &records); err != nil {
		t.Fatal(err)
	}
	proof := make([]executionstorage.MySQLMongoProofRow, 0, len(records))
	for _, record := range records {
		proof = append(proof, executionstorage.MySQLMongoProofRow{Kind: record.Kind, ID: record.ID, Encoded: record.Data})
	}
	return proof
}
