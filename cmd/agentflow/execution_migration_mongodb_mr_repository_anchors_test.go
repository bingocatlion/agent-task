// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"bytes"
	"encoding/json"
	"os"
	"strings"
	"testing"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/repositorystore"
	executionmongo "agentflow/internal/runstore/mongodb"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestMySQLMongoMRRepositoryAnchorsOffline(t *testing.T) {
	mode := os.Getenv("MANTIS_EXECUTION_TEST_MYSQL_MONGODB_MR_REPOSITORY_ANCHORS")
	if mode == "" {
		t.Skip("requires fresh authenticated MySQL and MongoDB fixtures for each archive shape")
	}
	if mode != "empty" && mode != "populated" {
		t.Fatal("use empty or populated with a fresh dedicated fixture")
	}
	ctx := t.Context()
	source, reader, admin, journal, candidateID, cli := prepareMySQLMongoHistoryOffline(t)
	const project, issue = myMongoFixtureProject, myMongoFixtureIssue
	const repository = "mr-archive-repository"
	const remote = "https://reviews.example.test/team/code"
	const key = "gitlab:reviews.example.test/team/code"
	const review = remote + "/-/merge_requests/7"
	var count int
	mysqlExecFixture(t, source, `UPDATE issues SET payload=JSON_OBJECT('id',id,'projectId',project_id) WHERE id=?`, issue)
	if mode == "populated" {
		count = 1
		mysqlExecFixture(t, source, `INSERT INTO repositories (id,project_id,name,payload)
			VALUES (?,?,'Original code',JSON_OBJECT('id',?,'projectId',?,'provider','https','cloneUrl',?,'webUrl',?))`,
			repository, project, repository, project, remote+".git", remote)
		mysqlExecFixture(t, source, `UPDATE issues SET payload=JSON_SET(payload,'$.deliveryMrs',
			JSON_ARRAY(JSON_OBJECT('project',?,'iid',7,'repositoryId',?,'url',?))) WHERE id=?`, key, repository, review, issue)
		mysqlExecFixture(t, source, `INSERT INTO mr_delivery_states (mr_project,mr_iid,issue_id,mr_url,state,target_branch,merged_at)
			VALUES (?,7,?,?,'merged','main','2026-10-03 09:01:02.345')`, key, issue, review)
	}
	archiveOptions := executionstorage.MySQLMongoOfflineHistory{MRRepositoryAnchors: true}
	planFor := func(options executionstorage.MySQLMongoOfflineHistory) executionstorage.MySQLMongoProjectExportPlan {
		t.Helper()
		plan, err := executionstorage.PlanMySQLMongoProjectExportWithHistory(ctx, reader, project, options)
		if err != nil {
			t.Fatal(err)
		}
		return plan
	}
	v1Options := executionstorage.MySQLMongoOfflineHistory{MR: true, IssueRoster: true}
	v2Options := executionstorage.MySQLMongoOfflineHistory{MRLineage: true, IssueRoster: true}
	v1, v2, plan := planFor(v1Options), planFor(v2Options), planFor(archiveOptions)
	if v1.MRHistoryVersion != executionstorage.MySQLMongoMRHistoryVersion ||
		v2.MRHistoryVersion != executionstorage.MySQLMongoMRLineageVersion ||
		plan.MRHistoryVersion != executionstorage.MySQLMongoMRRepositoryAnchorsVersion ||
		plan.Counts.MRHistoryRows != count || plan.Counts.MRRepositoryAnchors != count || plan.Counts.IssueRosterRows != 1 ||
		plan.SourceSHA256 == v1.SourceSHA256 || plan.SourceSHA256 == v2.SourceSHA256 {
		t.Fatalf("independent v3 source coverage is incorrect: %+v", plan)
	}
	rejectPlan := func(want string) {
		t.Helper()
		got, err := executionstorage.PlanMySQLMongoProjectExportWithHistory(ctx, reader, project, archiveOptions)
		if err == nil || !strings.Contains(err.Error(), want) || got.SourceSHA256 != "" {
			t.Fatalf("invalid source authority produced a plan: %+v %v", got, err)
		}
	}
	mysqlExecFixture(t, source, `INSERT INTO mr_delivery_states (mr_project,mr_iid,issue_id,state)
		VALUES ('foreign/hidden',1,'missing-foreign-issue','opened')`)
	rejectPlan("complete original MR and repository ledgers")
	mysqlExecFixture(t, source, "DELETE FROM mr_delivery_states WHERE mr_project='foreign/hidden'")
	mysqlExecFixture(t, source, "INSERT INTO repositories (id,project_id,payload) VALUES ('foreign-repository','unrelated-sql-project','{}')")
	rejectPlan("complete original MR and repository ledgers")
	mysqlExecFixture(t, source, "DELETE FROM repositories WHERE id='foreign-repository'")
	if mode == "populated" {
		mysqlExecFixture(t, source, "UPDATE repositories SET payload=JSON_SET(payload,'$.cloneUrl',?) WHERE id=?",
			"https://private-sql-marker@reviews.example.test/team/code.git", repository)
		rejectPlan("exact scoped catalog entry and hosted coordinates")
		if again := planFor(v2Options); again != v2 {
			t.Fatalf("v3 added restrictions to the v2 proof: %+v", again)
		}
		mysqlExecFixture(t, source, "UPDATE repositories SET payload=JSON_SET(payload,'$.cloneUrl',?) WHERE id=?", remote+".git", repository)
	}
	intent := executionmongo.MySQLMongoProjectMigration{BatchID: "mr-repository-anchors", ProjectID: project,
		SourceSHA256: plan.SourceSHA256, SourceIdentitySHA256: plan.SourceIdentitySHA256, TargetIdentitySHA256: candidateID}
	flag := "-" + mongoMRRepositoryAnchorsFlag
	rawPlan, err := cli.run(ctx, migrationMongoPlanAction, intent, cli.source, flag)
	var printedPlan executionstorage.MySQLMongoProjectExportPlan
	if err != nil || json.Unmarshal(rawPlan, &printedPlan) != nil || printedPlan != plan {
		t.Fatalf("real CLI did not reproduce v3 plan: %v", err)
	}
	mysqlExecFixture(t, source, "SET PERSIST super_read_only = ON")
	thaw := func() {
		mysqlExecFixture(t, source, "RESET PERSIST IF EXISTS super_read_only")
		mysqlExecFixture(t, source, "SET GLOBAL super_read_only = OFF")
		mysqlExecFixture(t, source, "SET GLOBAL read_only = OFF")
	}
	t.Cleanup(thaw)
	reject := func(client *mysqlMongoMigrationFixtureCLI, action, dsn, want string, flags ...string) {
		t.Helper()
		if raw, err := client.run(ctx, action, intent, dsn, flags...); err == nil || len(raw) != 0 || !strings.Contains(err.Error(), want) {
			t.Fatalf("expected %s without a receipt: %v", want, err)
		}
	}
	candidateRepos := admin.Collection("execution_repositories")
	if count > 0 {
		reject(cli, migrationMongoStageAction, cli.source, "repository roster differs", flag)
		// The isolated candidate administrator prepares the repository through
		// the existing store. Stage and verification logins cannot write it.
		repositories, err := executionmongo.OpenRepositoriesRepo(ctx, admin)
		if err != nil {
			t.Fatal(err)
		}
		value := domain.Repository{ID: repository, ProjectID: project, Name: "Candidate code",
			Provider: domain.RepositoryProviderHTTPS, CloneURL: remote + ".git", WebURL: remote}
		if _, err := repositories.SaveRepository(ctx, value, domain.Repository{}, repositorystore.Actor{UserID: myMongoFixtureUser}); err != nil {
			t.Fatal(err)
		}
	}
	rawStage, err := cli.run(ctx, migrationMongoStageAction, intent, cli.source, flag)
	var stage executionmongo.MySQLMongoProjectReceipt
	if err != nil || json.Unmarshal(rawStage, &stage) != nil || stage.MRHistoryVersion != plan.MRHistoryVersion ||
		stage.MRHistoryRowCount != count || stage.MRRepositoryAnchorCount != count || stage.IssueRosterRowCount != 1 || stage.TargetWriteAuthorized {
		t.Fatalf("stage did not commit the exact source proof and candidate check: %+v %v", stage, err)
	}
	read := func() {
		t.Helper()
		raw, err := cli.run(ctx, migrationMongoVerifyAction, intent, mongoMigrationInvalidFixtureSecret)
		if err != nil || !bytes.Equal(raw, rawStage) {
			t.Fatalf("independent readback changed stage output: %v", err)
		}
		for _, private := range []string{key, review, repository, "private-sql-marker"} {
			if bytes.Contains(raw, []byte(private)) {
				t.Fatalf("operator receipt exposed original review or repository coordinates")
			}
		}
	}
	read()
	frozenFlag := "-" + mongoVerifyFrozenSourceFlag
	frozen, err := cli.run(ctx, migrationMongoVerifyAction, intent, cli.source, frozenFlag)
	var replay executionmongo.MySQLMongoFrozenSourceVerification
	if err != nil || json.Unmarshal(frozen, &replay) != nil || replay.Stage != stage || replay.TargetWriteAuthorized {
		t.Fatalf("v3 did not recheck its original frozen source and preinstalled destination: %+v %v", replay, err)
	}
	wrongReader := *cli
	wrongReader.reader = cli.stager
	reject(&wrongReader, migrationMongoVerifyAction, cli.source, "exact dedicated operation login", frozenFlag)
	proof := readMySQLMongoMRLineageProof(t, cli)
	history, err := executionstorage.ReadMySQLMongoProjectHistory(executionstorage.MySQLMongoHistoryProof{
		ProjectID: project, ProjectVersion: stage.Version, SourceSHA256: stage.SourceSHA256,
		MRVersion: stage.MRHistoryVersion, MRRowCount: stage.MRHistoryRowCount, MRRepositoryAnchorCount: stage.MRRepositoryAnchorCount,
		IssueRosterVersion: stage.IssueRosterVersion, IssueRosterRowCount: stage.IssueRosterRowCount,
	}, proof)
	if err != nil || len(history.MRRepositoryAnchors) != count || len(history.MR) != count {
		t.Fatalf("independent typed authority readback is incomplete: %+v %v", history, err)
	}
	if count == 0 {
		return
	}
	wantAnchor := executionstorage.MySQLMongoMRRepositoryAnchor{ProjectID: project, RepositoryID: repository,
		CatalogProvider: "https", Provider: "gitlab", Host: "reviews.example.test", RemoteRepository: "team/code"}
	if history.MRRepositoryAnchors[0] != wantAnchor {
		t.Fatalf("unexpected stored repository anchor: %+v", history.MRRepositoryAnchors[0])
	}

	receiptCollection := journal.Collection(myMongoFixtureJournal)
	changeClaimedAnchorCount := func(count int) {
		t.Helper()
		result, err := receiptCollection.UpdateOne(ctx, bson.M{"_id": "stage"}, bson.M{"$set": bson.M{"mr_repository_anchor_count": count}})
		if err != nil || result.MatchedCount != 1 {
			t.Fatalf("could not change isolated candidate anchor count: %v", err)
		}
	}
	changeClaimedAnchorCount(2)
	reject(cli, migrationMongoVerifyAction, mongoMigrationInvalidFixtureSecret, "repository anchors lack exact original scope")
	changeClaimedAnchorCount(1)
	setOwner := func(owner string) {
		t.Helper()
		result, err := candidateRepos.UpdateOne(ctx, bson.M{"_id": repository}, bson.M{"$set": bson.M{"project_id": owner}})
		if err != nil || result.MatchedCount != 1 {
			t.Fatalf("could not change isolated repository ownership: %v", err)
		}
	}
	setOwner("foreign-candidate-project")
	reject(cli, migrationMongoVerifyAction, mongoMigrationInvalidFixtureSecret, "ownership or hosted coordinates differ")
	setOwner(project)
	var nativeRepo struct {
		Payload []byte `bson:"payload"`
	}
	if err := candidateRepos.FindOne(ctx, bson.M{"_id": repository}).Decode(&nativeRepo); err != nil {
		t.Fatal(err)
	}
	repositoryPayload := bytes.Replace(nativeRepo.Payload, []byte(remote), []byte("https://different.example.test/team/code"), 1)
	if bytes.Equal(repositoryPayload, nativeRepo.Payload) {
		t.Fatal("candidate repository lacked the expected hosted coordinates")
	}
	setPayload := func(payload []byte) {
		t.Helper()
		if _, err := candidateRepos.UpdateOne(ctx, bson.M{"_id": repository}, bson.M{"$set": bson.M{"payload": payload}}); err != nil {
			t.Fatal(err)
		}
	}
	setPayload(repositoryPayload)
	reject(cli, migrationMongoVerifyAction, mongoMigrationInvalidFixtureSecret, "ownership or hosted coordinates differ")
	setPayload(nativeRepo.Payload)
	native := admin.Collection("execution_mr_delivery_states")
	collision := bson.D{{Key: "project", Value: key}, {Key: "iid", Value: 7}}
	if _, err := native.InsertOne(ctx, bson.D{{Key: "_id", Value: collision}, {Key: "issue_id", Value: "foreign-issue"},
		{Key: "registration_project", Value: "foreign-candidate-project"}}); err != nil {
		t.Fatal(err)
	}
	reject(cli, migrationMongoVerifyAction, mongoMigrationInvalidFixtureSecret, "empty native MR ledger")
	if _, err := native.DeleteOne(ctx, bson.D{{Key: "_id", Value: collision}}); err != nil {
		t.Fatal(err)
	}
	read()
	thaw()
	mysqlExecFixture(t, source, "UPDATE repositories SET payload=JSON_SET(payload,'$.cloneUrl',?) WHERE id=?", remote+"-replacement.git", repository)
	if planFor(v1Options) != v1 || planFor(v2Options) != v2 {
		t.Fatal("later repository coordinates changed predecessor archive bytes")
	}
	mysqlExecFixture(t, source, "SET PERSIST super_read_only = ON")
	reject(cli, migrationMongoVerifyAction, cli.source, "exact scoped catalog entry and hosted coordinates", frozenFlag)
	read()
}
