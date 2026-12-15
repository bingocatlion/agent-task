// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

func TestMongoExecutionCatalogAdministration(t *testing.T) {
	ctx, db := testDatabase(t, nil)
	admin := executionCatalogAction(t)
	status, err := admin(ctx, db, "status")
	if err != nil || status.Service != "execution" || status.Driver != "mongodb" || status.Version != 0 || status.TargetVersion != schemaVersion ||
		len(status.History) != 0 || len(status.Pending) != schemaVersion || len(status.Attempts) != 0 {
		t.Fatalf("unexpected empty catalog status: %+v error=%v", status, err)
	}
	assertEmptyMongoCatalog(t, ctx, db)
	if audit, err := admin(ctx, db, "upgrade"); err == nil || audit.Version != 0 {
		t.Fatalf("upgrade initialized an empty database: %+v error=%v", audit, err)
	}
	assertEmptyMongoCatalog(t, ctx, db)
	installed, err := admin(ctx, db, "init")
	if err != nil || installed.Version != schemaVersion || len(installed.History) != schemaVersion || len(installed.Pending) != 0 {
		t.Fatalf("initialization failed: %+v error=%v", installed, err)
	}
	for i, record := range installed.History {
		if _, err := time.Parse(time.RFC3339Nano, record.Applied); err != nil || record.Version != i+1 ||
			record.Filename != status.Pending[i].Filename || record.SHA256 != status.Pending[i].SHA256 || record.BatchID != "" {
			t.Fatalf("unexpected MongoDB release receipt: %+v", record)
		}
	}
	for _, action := range []string{"status", "init", "upgrade"} {
		audit, err := admin(ctx, db, action)
		if err != nil || !slices.Equal(audit.History, installed.History) || len(audit.Pending) != 0 {
			t.Fatalf("%s rewrote installed history: %+v error=%v", action, audit, err)
		}
	}
	ledger := db.Collection(schemaHistory)
	const badVersion = 7
	if _, err := ledger.UpdateOne(ctx, idFilter(badVersion), setFields(bson.D{{Key: "sha256", Value: "corrupt-record"}})); err != nil {
		t.Fatal(err)
	}
	for _, action := range []string{"status", "init", "upgrade"} {
		audit, err := admin(ctx, db, action)
		if err == nil || !strings.Contains(err.Error(), "invalid migration metadata") || audit.Version != badVersion-1 ||
			!slices.Equal(audit.History, installed.History[:badVersion-1]) {
			t.Fatalf("%s did not preserve the verified history on checksum corruption: %+v error=%v", action, audit, err)
		}
	}
	if _, err := ledger.UpdateOne(ctx, idFilter(badVersion), setFields(bson.D{{Key: "sha256", Value: installed.History[badVersion-1].SHA256}})); err != nil {
		t.Fatal(err)
	}
	if _, err := ledger.InsertOne(ctx, schemaRecord{Version: schemaVersion + 1, Filename: "future.json", SHA256: "future", AppliedAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	if audit, err := admin(ctx, db, "status"); err == nil || !strings.Contains(err.Error(), "unsupported MongoDB execution schema version") ||
		!slices.Equal(audit.History, installed.History) {
		t.Fatalf("accepted a future ledger version or lost its verified prefix: %+v error=%v", audit, err)
	}
}

func TestMongoExecutionCatalogAdministrationResumesV6Upgrade(t *testing.T) {
	ctx, db := testDatabase(t, nil)
	admin := executionCatalogAction(t)
	plans, err := readMigrations()
	if err != nil {
		t.Fatal(err)
	}
	const previousVersion = 6
	if err := installMigrations(ctx, db, plans[:previousVersion]); err != nil {
		t.Fatal(err)
	}
	prior, err := admin(ctx, db, "status")
	if err != nil || prior.Version != previousVersion || len(prior.Pending) == 0 || prior.Pending[0].Version != previousVersion+1 {
		t.Fatalf("unexpected pre-upgrade audit: %+v error=%v", prior, err)
	}
	const id = "catalog-admin-legacy-workspace"
	seedAccessRun(t, ctx, &RunsRepo{db: db}, id, domain.RunKindWorkspace, "historical-issue")
	snapshots := db.Collection(runSnapshots)
	var stored runSnapshot
	if err := snapshots.FindOne(ctx, idFilter(id)).Decode(&stored); err != nil {
		t.Fatal(err)
	}
	breakSource := bson.D{
		{Key: "$unset", Value: bson.D{{Key: "access", Value: ""}}},
		{Key: "$set", Value: bson.D{{Key: "payload", Value: []byte("corrupt fixture payload")}}},
	}
	if _, err := snapshots.UpdateOne(ctx, idFilter(id), breakSource); err != nil {
		t.Fatal(err)
	}
	if audit, err := admin(ctx, db, "upgrade"); err == nil || !slices.Equal(audit.History, prior.History) {
		t.Fatalf("a failed backfill advanced history: %+v error=%v", audit, err)
	}
	if _, err := snapshots.UpdateOne(ctx, idFilter(id), setFields(bson.D{{Key: "payload", Value: stored.Payload}})); err != nil {
		t.Fatal(err)
	}
	audit, err := admin(ctx, db, "upgrade")
	if err != nil || audit.Version != schemaVersion || !slices.Equal(audit.History[:previousVersion], prior.History) {
		t.Fatalf("repair and retry did not retain existing releases: %+v error=%v", audit, err)
	}
	runs, err := OpenRunsRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	if scope, found, err := runs.RunAccess(id); err != nil || !found || !scope.PersonalWorkspace || scope.ResponsibleUserID != 12 {
		t.Fatalf("legacy workspace authorization was not backfilled: %+v found=%t error=%v", scope, found, err)
	}
}

func TestMongoExecutionCatalogAdministrationRejectsHubNamespace(t *testing.T) {
	ctx, execution := testDatabase(t, nil)
	admin := executionCatalogAction(t)
	hub := executionDatabase(execution.Client().Database(execution.Name() + "_hub"))
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := hub.Drop(cleanup); err != nil {
			t.Error(err)
		}
	})
	const marker = "fixture-hub-ledger"
	if _, err := hub.Collection("schema_migrations").InsertOne(ctx, idFilter(marker)); err != nil {
		t.Fatal(err)
	}
	for _, action := range []string{"status", "init", "upgrade"} {
		if _, err := admin(ctx, hub, action); err == nil || !strings.Contains(err.Error(), "non-execution collections") {
			t.Fatalf("%s accepted a database with a Hub catalog: %v", action, err)
		}
	}
	if err := InstallDispatchCatalog(ctx, hub); err == nil || !strings.Contains(err.Error(), "non-execution collections") {
		t.Fatalf("direct catalog installation accepted a database with a Hub catalog: %v", err)
	}
	if audit, err := admin(ctx, execution, "init"); err != nil || audit.Version != schemaVersion {
		t.Fatalf("isolated execution database could not be initialized: %+v error=%v", audit, err)
	}
	names, err := hub.ListCollectionNames(ctx, bson.D{})
	if err != nil || !slices.Equal(names, []string{"schema_migrations"}) {
		t.Fatalf("execution administration wrote to Hub namespaces: %v, %v", names, err)
	}
	requireCount(t, ctx, hub.Collection("schema_migrations"), idFilter(marker), 1)
}

func assertEmptyMongoCatalog(t *testing.T, ctx context.Context, db *mongo.Database) {
	t.Helper()
	if collections, err := db.ListCollectionNames(ctx, bson.D{}); err != nil || len(collections) != 0 {
		t.Fatalf("read-only audit or rejected upgrade wrote namespaces: %v, %v", collections, err)
	}
}

// An optional built binary exercises the actual entrypoint against the same
// isolated databases and the v6 fixture constructed by these tests.
func executionCatalogAction(t *testing.T) func(context.Context, *mongo.Database, string) (executionstorage.Audit, error) {
	t.Helper()
	binary := os.Getenv("MANTIS_EXECUTION_TEST_MONGODB_CLI")
	if binary == "" {
		return func(ctx context.Context, db *mongo.Database, action string) (executionstorage.Audit, error) {
			if action == "status" {
				return AuditExecutionCatalog(ctx, db)
			}
			return ApplyExecutionCatalog(ctx, db, action == "init")
		}
	}
	workDir := t.TempDir()
	uri := os.Getenv("MANTIS_EXECUTION_TEST_MONGODB_URI")
	return func(ctx context.Context, db *mongo.Database, action string) (executionstorage.Audit, error) {
		cmd := exec.CommandContext(ctx, binary, "-db-driver", "mongodb", "-db-action", action)
		cmd.Dir = workDir
		cmd.Env = append(os.Environ(),
			"MANTIS_EXECUTION_MONGODB_DATABASE="+db.Name(), "MANTIS_EXECUTION_MONGODB_URI="+uri,
			"MANTIS_EXECUTION_MONGODB_MIGRATION_URI="+uri, "MANTIS_MONGODB_DATABASE=mantis", "MANTIS_MONGODB_URI=")
		var stdout, stderr bytes.Buffer
		cmd.Stdout, cmd.Stderr = &stdout, &stderr
		processErr := cmd.Run()
		if strings.Contains(stdout.String()+stderr.String(), uri) {
			t.Fatal("CLI disclosed the connection URI in process output")
		}
		var audit executionstorage.Audit
		if err := json.Unmarshal(stdout.Bytes(), &audit); err != nil {
			t.Fatalf("execution admin did not emit an audit object: %v, %s", processErr, stderr.String())
		}
		if processErr != nil {
			return audit, fmt.Errorf("%w: %s", processErr, stderr.String())
		}
		if stderr.Len() != 0 {
			t.Fatalf("unexpected execution admin stderr: %s", stderr.String())
		}
		return audit, nil
	}
}
