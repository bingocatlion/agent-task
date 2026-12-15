// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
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
		{"attempt insert", candidate.Database, issueDispatchAttempts, "insert", true, true},
		{"historical task insert", candidate.Database, issueDispatchTasks, "insert", true, true},
		{"historical task update", candidate.Database, issueDispatchTasks, "update", true, false},
		{"fabricated issue command insert", candidate.Database, issueDispatchReceipts, "insert", true, false},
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

func TestMySQLMongoIssueDispatchStageReplicaSet(t *testing.T) {
	ctx, repo := testRepo(t, nil)
	db := repo.db
	target := mongoMigrationTarget{execution: db, journal: db.Collection(mysqlMongoJournal)}
	if err := db.CreateCollection(ctx, mysqlMongoJournal); err != nil {
		t.Fatal(err)
	}
	snapshot := newMySQLMongoIssueDispatchSnapshot(t)
	project := snapshot.Project.ID
	if _, err := db.Collection(projectEntries).InsertOne(ctx, projectDoc{ID: project, Payload: []byte(`{"id":"project"}`)}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Collection(issueEntries).InsertOne(ctx, issueDoc{ID: "issue", ProjectID: project, Number: 7,
		Payload: snapshot.IssueDispatchAnchors[0].Payload}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Collection(issueCounters).InsertOne(ctx, bson.D{{Key: "_id", Value: project}, {Key: "value", Value: 7}}); err != nil {
		t.Fatal(err)
	}
	native, err := projectMySQLMongoSnapshot(snapshot)
	if err != nil {
		t.Fatal(err)
	}
	intent := MySQLMongoProjectMigration{BatchID: "test-stage", ProjectID: project, SourceSHA256: snapshot.Plan.SourceSHA256}
	stage := func(checkSource func(context.Context) error) (MySQLMongoProjectReceipt, error) {
		return transaction(ctx, db.Client(), func(ctx context.Context) (MySQLMongoProjectReceipt, error) {
			return insertMySQLMongoProject(ctx, target, intent, snapshot, native, checkSource)
		})
	}
	rolledBack := errors.New("source changed before commit")
	if _, err := stage(func(context.Context) error { return rolledBack }); !errors.Is(err, rolledBack) {
		t.Fatalf("expected failure after transactional writes, got %v", err)
	}
	for _, coll := range []*mongo.Collection{target.journal, db.Collection(runSnapshots), db.Collection(dispatchKeys),
		db.Collection(issueDispatchAttempts), db.Collection(issueDispatchTasks), db.Collection(issueDispatchReceipts)} {
		if err := coll.FindOne(ctx, bson.D{}).Err(); !errors.Is(err, mongo.ErrNoDocuments) {
			t.Fatalf("failed stage left data in %s: %v", coll.Name(), err)
		}
	}
	receipt, err := stage(func(context.Context) error { return nil })
	if err != nil || receipt.RootCount != 2 || receipt.IssueDispatchAttemptCount != 3 || receipt.IssueDispatchTaskCount != 2 ||
		receipt.TargetWriteAuthorized || receipt.OriginalRunID != "run-original" {
		t.Fatalf("stage receipt lost ordinary history: %+v %v", receipt, err)
	}
	if replay, err := checkMySQLMongoProjectReceipt(ctx, target, intent); err != nil || replay != receipt {
		t.Fatalf("independent verification differs from stage: %+v %v", replay, err)
	}
	if replay, err := stage(func(context.Context) error { return errors.New("replay contacted source") }); err != nil || replay != receipt {
		t.Fatalf("stage replay differs from first commit: %+v %v", replay, err)
	}
	if err := db.Collection(issueDispatchReceipts).FindOne(ctx, bson.D{}).Err(); !errors.Is(err, mongo.ErrNoDocuments) {
		t.Fatalf("stage fabricated a keyed Issue dispatch receipt: %v", err)
	}
	if _, err := db.Collection(issueDispatchAttempts).UpdateOne(ctx, idFilter(native.issueDispatch.attempts[0].ID),
		setFields(bson.D{{Key: "finished_at", Value: "2026-12-15T08:20:00.321Z"}})); err != nil {
		t.Fatal(err)
	}
	if _, err := checkMySQLMongoProjectReceipt(ctx, target, intent); err == nil || !strings.Contains(err.Error(), "native candidate data differs") {
		t.Fatalf("verification accepted loss of a submillisecond outcome timestamp: %v", err)
	}
	// Even a receipt with a refreshed raw native checksum must match the
	// independently supplied source proof, including the original timestamps.
	digest, err := digestMySQLMongoNative(ctx, db, receipt.Version)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := target.journal.UpdateOne(ctx, idFilter(mysqlMongoReceiptID), setFields(bson.D{{Key: "native_sha256", Value: digest}})); err != nil {
		t.Fatal(err)
	}
	if _, err := checkMySQLMongoProjectReceipt(ctx, target, intent); err == nil || !strings.Contains(err.Error(), "exact readback") {
		t.Fatalf("verification trusted mutated native history over the original source proof: %v", err)
	}
}

func TestMySQLMongoIssueDispatchProjectionVersionAndExactPayload(t *testing.T) {
	source := newMySQLMongoIssueDispatchSnapshot(t)
	var proof mysqlMongoIssueDispatchProof
	for _, row := range source.ProofRows {
		if err := proof.collect(row); err != nil {
			t.Fatal(err)
		}
	}
	if err := proof.checkIssueSequences(); err != nil {
		t.Fatal(err)
	}
	native, err := projectMySQLMongoSnapshot(source)
	if err != nil || len(native.runs) != 2 || len(native.dispatches) != 1 {
		t.Fatalf("ordinary Issue dispatch and original keyed run were not independently projected: %+v %v", native, err)
	}
	attempt := native.issueDispatch.attempts[0]
	if attempt.FinishedAt != "2026-12-15T08:20:00.321456789Z" || string(attempt.Reservation) != string(proof.ledger.Attempts[0].Reservation) {
		t.Fatal("projection lost exact reservation data")
	}
	current := native.issueDispatch.tasks[0]
	task, err := current.task()
	if err != nil || current.CreatedAt != "2026-12-15T08:20:00.321456Z" || task.CreatedAt.Nanosecond() != 321456789 ||
		current.Generation != 2 || current.IssueSequence != 2 || task.RunID != "run-original" ||
		string(current.Payload) != string(proof.ledger.Tasks[0].Payload) {
		t.Fatal("projection lost the current Task, SQL column timestamps, or original application stamps")
	}
	source.Roots = source.Roots[1:]
	source.Plan.OriginalRunID = "run-second"
	source.Plan.Counts.RootRuns = 1
	if _, err := projectMySQLMongoSnapshot(source); err == nil || !strings.Contains(err.Error(), "missing its exact original Run") {
		t.Fatalf("accepted a current Issue dispatch Task without its original Run: %v", err)
	}
	source.Roots = nil
	source.Plan.OriginalRunID = ""
	source.Plan.Counts.RootRuns = 0
	source.IssueDispatch.Attempts = source.IssueDispatch.Attempts[2:]
	source.IssueDispatch.Tasks = source.IssueDispatch.Tasks[1:]
	source.Dispatches = nil
	native, err = projectMySQLMongoSnapshot(source)
	if err != nil || len(native.runs) != 0 || len(native.issueDispatch.tasks) != 1 {
		t.Fatalf("a retired-only ledger needs no synthetic Run: %+v %v", native, err)
	}
}

func TestMySQLMongoLegacyGuardedCatalogReplicaSet(t *testing.T) {
	ctx, db := testDatabase(t, nil)
	plans, err := readMigrations()
	if err != nil {
		t.Fatal(err)
	}
	if err := installMigrations(ctx, db, plans[:mysqlMongoLegacyCatalogVersion]); err != nil {
		t.Fatal(err)
	}
	audit, err := administerCatalog(ctx, db, false, false, true)
	if err != nil || !mySQLMongoLegacyCatalog(ctx, db, audit) {
		t.Fatalf("legacy guarded compatibility requires a valid complete v21 catalog: %+v %v", audit, err)
	}
	if _, err := notificationServerNow(ctx, db); err != nil {
		t.Fatalf("legacy guarded worker lost its audited outbox clock: %v", err)
	}
	if _, _, err := OpenExecutionStores(ctx, db, nil); err == nil || !strings.Contains(err.Error(), "pending") {
		t.Fatalf("ordinary startup also bypassed the v22 catalog requirement: %v", err)
	}
	if err := db.CreateCollection(ctx, mysqlMongoRuntimeFence); err != nil {
		t.Fatal(err)
	}
	if _, err := inventoryMySQLMongoReverseCollections(ctx, db, audit.Version); err != nil {
		t.Fatalf("legacy reverse inventory rejected its audited v21 collections: %v", err)
	}
	if err := db.CreateCollection(ctx, issueDispatchAttempts); err != nil {
		t.Fatal(err)
	}
	if mySQLMongoLegacyCatalog(ctx, db, audit) {
		t.Fatal("guarded compatibility admitted a partially installed newer catalog")
	}
	if _, err := inventoryMySQLMongoReverseCollections(ctx, db, audit.Version); err == nil {
		t.Fatal("legacy reverse inventory admitted a collection from an uncommitted newer catalog")
	}
}

func newMySQLMongoIssueDispatchSnapshot(t *testing.T) executionstorage.MySQLMongoProjectSnapshot {
	t.Helper()
	stamp := time.Date(2026, 12, 15, 8, 20, 0, 321456789, time.UTC)
	format := stamp.Format(time.RFC3339Nano)
	const workflow = "workflow"
	encode := func(v any) []byte {
		data, err := json.MarshalIndent(v, "", " ")
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	root := func(id, task string) executionstorage.MySQLMongoProjectRoot {
		return executionstorage.MySQLMongoProjectRoot{Root: &executionstorage.MySQLSettledMigrationRoot{Run: executionstorage.MySQLMigrationRootRun{
			ID: id, WorkflowID: workflow, Status: "succeeded", ExecutionContext: encode(domain.TelemetryContext{ProjectID: "project", IssueID: "issue", TaskID: task}),
			CreatedAt: sql.NullTime{Time: stamp, Valid: true}, UpdatedAt: sql.NullTime{Time: stamp, Valid: true},
		}}}
	}
	anchor := executionstorage.MySQLIssueDispatchAnchor{ID: "issue", Exists: true, IssueSequence: 3, LatestTaskID: "task-original",
		Payload: encode(domain.Issue{ID: "issue", ProjectID: "project", Number: 7, Status: "in_review", LatestTaskID: "task-original"})}
	snapshot := executionstorage.MySQLMongoProjectSnapshot{
		Plan: executionstorage.MySQLMongoProjectExportPlan{Version: executionstorage.MySQLMongoIssueDispatchExportVersion,
			ProjectID: "project", OriginalRunID: "run-original", Counts: executionstorage.MySQLMongoProjectCounts{
				RootRuns: 2, IssueDispatchAttempts: 3, IssueDispatchTasks: 2, PresentDispatches: 1,
			}},
		Project:              executionstorage.MySQLMigrationProjectEvidence{ID: "project"},
		ProjectReferences:    []byte(`{"id":"project","archivedAt":null,"workflowId":null,"sopBindings":null,"sopPlaybooks":null}`),
		IssueDispatchAnchors: []executionstorage.MySQLIssueDispatchAnchor{anchor},
		Roots:                []executionstorage.MySQLMongoProjectRoot{root("run-original", "task-original"), root("run-second", "legacy-task")},
		Dispatches: []executionstorage.MySQLMongoDispatch{{Key: "legacy-run-key", RunID: "run-second", Disposition: "present",
			Fingerprint: strings.Repeat("a", 64), CreatedAt: stamp.Truncate(time.Millisecond)}},
	}
	row := func(kind, id string, values ...any) {
		snapshot.ProofRows = append(snapshot.ProofRows, executionstorage.MySQLMongoProofRow{Kind: kind, ID: id, Encoded: encode(values)})
	}
	for _, item := range []struct {
		id, key, state, run, status, reason string
		generation, sequence, actor         int64
		current                             bool
	}{
		{"task-original", "13:task-original:1", "released", "", "", "", 1, 1, 0, false},
		{"task-original", "13:task-original:2", "started", "run-original", "completed", "", 2, 2, 0, true},
		{"task-retired", "12:task-retired:1", "abandoned", "", "abandoned", "original operator reason", 1, 3, 55, true},
	} {
		payload := domain.Task{ID: item.id, IssueID: "issue", WorkflowID: workflow, CreatedAt: stamp, UpdatedAt: stamp,
			Status: "queued", DispatchGeneration: item.generation, DispatchReservedAt: &stamp}
		attempt := executionstorage.MySQLIssueDispatchAttempt{TaskID: item.id, IssueID: "issue", ProjectID: "project", WorkflowID: workflow,
			State: item.state, RunID: item.run, Reason: item.reason, FinishedAt: format, Generation: item.generation,
			IssueSequence: item.sequence, ActorID: item.actor, Reservation: encode(payload)}
		snapshot.IssueDispatch.Attempts = append(snapshot.IssueDispatch.Attempts, attempt)
		row("issue_dispatch_attempt", item.key, attempt, []byte(attempt.Reservation))
		if item.current {
			payload.Status, payload.RunID = item.status, item.run
			task := executionstorage.MySQLIssueDispatchTask{ID: item.id, IssueID: "issue", RunID: item.run, Status: item.status,
				Payload: encode(payload), CreatedAt: stamp.Truncate(time.Microsecond), UpdatedAt: stamp.Truncate(time.Microsecond)}
			snapshot.IssueDispatch.Tasks = append(snapshot.IssueDispatch.Tasks, task)
			row("issue_dispatch_task", item.id, task, []byte(task.Payload))
		}
	}
	row("issue_dispatch_anchor", anchor.ID, anchor, []byte(anchor.Payload))
	row("dispatch", "legacy-run-key", snapshot.Dispatches[0])
	row("run", "12:run-originalrun-original", "run-original")
	row("run", "10:run-secondrun-second", "run-second")
	var err error
	snapshot.Plan.SourceSHA256, err = executionstorage.HashMySQLMongoProjectRowsForVersion(snapshot.Plan.Version, snapshot.ProofRows)
	if err != nil {
		t.Fatal(err)
	}
	return snapshot
}
