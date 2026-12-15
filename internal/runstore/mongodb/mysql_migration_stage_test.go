// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"database/sql"
	"strings"
	"testing"
	"time"

	"agentflow/internal/executionstorage"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestMySQLMongoMigrationPrecisionAndGrantScope(t *testing.T) {
	date := time.Date(2026, 12, 15, 8, 20, 0, 321000000, time.UTC)
	input := executionstorage.MySQLMigrationRootRun{
		CreatedAt:          sql.NullTime{Time: date.Add(time.Microsecond), Valid: true},
		WorkspaceCleanedAt: sql.NullTime{Time: date, Valid: true},
	}
	if run, err := decodeMySQLMongoRun(input); err != nil || !run.CreatedAt.Equal(input.CreatedAt.Time) {
		t.Fatalf("MongoDB JSON header did not preserve original submillisecond creation time: %v", err)
	}
	input.WorkspaceCleanedAt.Time = date.Add(time.Microsecond)
	if _, err := decodeMySQLMongoRun(input); err == nil || !strings.Contains(err.Error(), "time precision") {
		t.Fatal("MongoDB BSON Date projection accepted an unrepresentable workspace timestamp")
	}

	if !sameMySQLMongoJSON([]byte(`{"high":9007199254741013,"x":null}`), []byte(`{"x":null, "high":9007199254741013}`)) ||
		sameMySQLMongoJSON([]byte(`{"high":9007199254741013}`), []byte(`{"high":9007199254741014}`)) ||
		sameMySQLMongoJSON([]byte(`{"x":null}`), []byte(`{}`)) {
		t.Fatal("MongoDB authority comparison changed exact JSON values or collapsed null")
	}

	candidate := MySQLMongoCandidate{Database: "execution_fixture", JournalDatabase: "journal_fixture"}
	for _, check := range []struct {
		name, db, collection, action string
		write, allowed               bool
	}{
		{"native insert", candidate.Database, runSnapshots, "insert", true, true},
		{"proof insert", candidate.JournalDatabase, mysqlMongoJournal, "insert", true, true},
		{"reader insert", candidate.JournalDatabase, mysqlMongoJournal, "insert", false, false},
		{"journal update", candidate.JournalDatabase, mysqlMongoJournal, "update", true, false},
		{"authority insert", candidate.Database, projectEntries, "insert", true, false},
		{"general candidate insert", candidate.Database, "", "insert", true, false},
		{"general readers outside scope", "admin", "", "find", false, false},
		{"unscoped read", "", "", "find", false, false},
		{"database wildcard user inspection", "", "", "viewUser", false, false},
	} {
		t.Run(check.name, func(t *testing.T) {
			data, err := bson.Marshal(bson.D{{Key: "db", Value: check.db}, {Key: "collection", Value: check.collection}})
			if err != nil {
				t.Fatal(err)
			}
			if allowedMySQLMongoPrivilege(candidate, bson.Raw(data), check.action, check.write) != check.allowed {
				t.Fatal("unexpected effective grant admission")
			}
		})
	}
	for _, check := range []struct {
		resource, action string
		allowed          bool
	}{
		{"cluster", "viewUser", true},
		{"cluster", "createUser", false},
		{"cluster", "find", false},
		{"anyResource", "viewUser", false},
	} {
		data, err := bson.Marshal(bson.D{{Key: check.resource, Value: true}})
		if err != nil {
			t.Fatal(err)
		}
		if allowedMySQLMongoPrivilege(candidate, bson.Raw(data), check.action, false) != check.allowed {
			t.Fatalf("unexpected %s privilege on %s", check.action, check.resource)
		}
	}

}
