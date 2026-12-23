// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"database/sql"
	"encoding/json"
	"testing"
	"time"

	"agentflow/internal/domain"

	"go.mongodb.org/mongo-driver/v2/bson"
)

const (
	mongoOriginalDeliveryFixtureRepository = "frozen-repo-mr-archive"
	mongoOriginalDeliveryFixtureName       = "Original delivery repository"
)

func seedMySQLMongoOriginalDelivery(t *testing.T, f mysqlMongoHandoffFixture) {
	t.Helper()
	ctx := t.Context()
	const remote = "https://reviews.example.test/team/rollback"
	const hosted = "gitlab:reviews.example.test/team/rollback"
	project, issue := myMongoFixtureProject, myMongoFixtureIssue
	at := time.Date(2026, 10, 3, 8, 9, 10, 123000000, time.UTC)
	repo := domain.Repository{ID: mongoOriginalDeliveryFixtureRepository, ProjectID: project, Name: mongoOriginalDeliveryFixtureName,
		Provider: domain.RepositoryProviderHTTPS, CloneURL: remote + ".git", WebURL: remote, DefaultBranch: "main", CreatedAt: at, UpdatedAt: at}
	payload, err := json.Marshal(repo)
	if err != nil {
		t.Fatal(err)
	}
	mysqlExecFixture(t, f.sourceAdmin, `INSERT INTO repositories (id,project_id,name,payload,created_at,updated_at)
		VALUES (?,?,?,?,?,?)`, repo.ID, project, repo.Name, payload, at, at)
	if _, err := f.admin.Collection("execution_repositories").InsertOne(ctx, bson.D{
		{Key: "_id", Value: repo.ID}, {Key: "project_id", Value: project}, {Key: "name", Value: repo.Name}, {Key: "payload", Value: payload},
	}); err != nil {
		t.Fatal(err)
	}
	mergedURL, openedURL := remote+"/-/merge_requests/7", remote+"/-/merge_requests/8"
	mysqlExecFixture(t, f.sourceAdmin, `UPDATE issues SET payload=JSON_SET(payload,'$.deliveryMrs',
		JSON_ARRAY(JSON_OBJECT('project',?,'iid',7,'repositoryId',?,'url',?),
		           JSON_OBJECT('project',?,'iid',8,'repositoryId',?,'url',?))) WHERE id=?`,
		hosted, repo.ID, mergedURL, hosted, repo.ID, openedURL, issue)
	var issuePayload []byte
	if err := f.sourceReader.QueryRowContext(ctx, "SELECT payload FROM issues WHERE id=?", issue).Scan(&issuePayload); err != nil {
		t.Fatal(err)
	}
	if _, err := f.admin.Collection("execution_issues").UpdateByID(ctx, issue, bson.D{
		{Key: "$set", Value: bson.D{{Key: "payload", Value: issuePayload}}},
	}); err != nil {
		t.Fatal(err)
	}
	mysqlExecFixture(t, f.sourceAdmin, `INSERT INTO mr_delivery_states
		(mr_project,mr_iid,issue_id,mr_url,state,target_branch,registered_by,merged_at,checked_at,created_at,updated_at)
		VALUES (?,7,?,?,'merged','main',?,?,NULL,?,?), (?,8,?,?,'opened','',NULL,NULL,?,?,?)`,
		hosted, issue, mergedURL, myMongoFixtureUser, at, at, at, hosted, issue, openedURL, at, at, at)
}

func setMongoOriginalDeliveryRepositoryName(t *testing.T, f mysqlMongoHandoffFixture, name string) {
	t.Helper()
	result, err := f.admin.Collection("execution_repositories").UpdateByID(t.Context(), mongoOriginalDeliveryFixtureRepository,
		bson.D{{Key: "$set", Value: bson.D{{Key: "name", Value: name}}}})
	if err != nil || result.MatchedCount != 1 {
		t.Fatalf("could not modify the isolated original repository anchor: %v", err)
	}
}

func assertMongoOriginalDeliveryFixtureRows(t *testing.T, original, restored *sql.DB) {
	t.Helper()
	for _, query := range []string{
		`SELECT JSON_ARRAY(id,project_id,name,payload,created_at,updated_at) FROM repositories ORDER BY id`,
		`SELECT JSON_ARRAY(mr_project,mr_iid,issue_id,mr_url,state,target_branch,registered_by,
			merged_at,checked_at,created_at,updated_at) FROM mr_delivery_states ORDER BY mr_project,mr_iid`,
	} {
		read := func(db *sql.DB) []string {
			t.Helper()
			rows, err := db.QueryContext(t.Context(), query)
			if err != nil {
				t.Fatal(err)
			}
			defer rows.Close()
			var values []string
			for rows.Next() {
				var raw string
				if err := rows.Scan(&raw); err != nil {
					t.Fatal(err)
				}
				values = append(values, raw)
			}
			if rows.Err() != nil || len(values) == 0 {
				t.Fatal("could not read the complete original delivery rows")
			}
			return values
		}
		want, got := read(original), read(restored)
		if len(got) != len(want) {
			t.Fatalf("inverse original delivery row count = %d, want %d", len(got), len(want))
		}
		for i, row := range got {
			if row != want[i] {
				t.Fatalf("inverse original delivery row %d differs from the frozen SQL cells", i)
			}
		}
	}
}
