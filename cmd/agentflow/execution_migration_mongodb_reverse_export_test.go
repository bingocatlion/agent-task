// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	executionmongo "agentflow/internal/runstore/mongodb"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
)

const mongoReverseNativeRun = "reverse-fixture-native-run"
const mongoReverseProjectName = "runtime updated isolated project"

func TestMySQLMongoReverseStageInputCLI(t *testing.T) {
	scenario := os.Getenv("MANTIS_EXECUTION_TEST_MYSQL_MONGODB_REVERSE_EXPORT")
	if scenario == "" {
		t.Skip("requires a fresh authorized MySQL/MongoDB reverse export fixture")
	}
	if !slices.Contains([]string{"rows", "unknown", "deleted", "precision"}, scenario) {
		t.Fatal("use a fresh fixture for each rows, unknown, deleted and precision scenario")
	}
	f := prepareMySQLMongoHandoffFixture(t, "authorize")
	f.narrowStager(t)
	_, authorization, err := f.decision(t, string(executionmongo.AuthorizeMySQLMongoHandoff), f.client.source, f.intent)
	if err != nil {
		t.Fatal(err)
	}
	intent := executionmongo.MySQLMongoReverseFenceIntent{Handoff: f.intent,
		AuthorizationSHA256: mongoReverseFixtureSHA(authorization), ReplicaSetID: mongoReverseFixtureReplicaSetID(t, f.admin)}
	f.configureReverseFenceRoles(t)
	runtimeURI := f.installRuntime(t)
	f.grantReverseExportFixtureWriter(t)
	f.runWorker(t, runtimeURI, intent.AuthorizationSHA256)
	runtime, _ := mongoMigrationFixtureClient(t, runtimeURI, f.intent.Candidate.Database)
	project := bson.D{{Key: "_id", Value: myMongoFixtureProject}}
	update := bson.D{{Key: "$set", Value: bson.D{{Key: "name", Value: mongoReverseProjectName}}}}
	if scenario != "unknown" {
		// The forward handoff fixture used an unmanaged probe field. Remove
		// it using the same authorized login before persisting typed history.
		update = append(update, bson.E{Key: "$unset", Value: bson.D{{Key: "candidate_handoff_write", Value: ""}}})
	}
	if result, err := runtime.Collection("execution_projects").UpdateOne(t.Context(), project, update); err != nil || result.ModifiedCount != 1 {
		t.Fatal("the authorized writer did not publish the native project metadata")
	}
	f.writeReverseExportFixtureHistory(t, runtime, scenario)
	f.dropReverseFixtureUser(t, f.intent.RuntimeAccount)
	sealed, err := f.reverseFence(t, migrationMongoReverseFence, intent, "", f.client.source)
	if err != nil {
		t.Fatal(err)
	}
	f.dropReverseFixtureUser(t, f.intent.Candidate.Stager)
	fenceSHA := mongoReverseFixtureSHA(sealed)
	f.assertReverseFenceReplay(t, intent, fenceSHA, sealed)

	if scenario != "rows" {
		reason := map[string]string{"unknown": "cannot prove the original native Run", "deleted": "missing, deleted or multiply bound native Run",
			"precision": "no exact MySQL DATETIME(6) representation"}[scenario]
		f.rejectReverseFence(t, migrationMongoReversePlan, intent, fenceSHA, f.client.source, reason)
		f.assertSourceFrozen(t)
		return
	}
	f.rejectReverseFence(t, migrationMongoReversePlan, intent, strings.Repeat("5", 64), f.client.source, "supplied SHA-256")
	planRaw, err := f.reverseFence(t, migrationMongoReversePlan, intent, fenceSHA, f.client.source)
	if err != nil {
		t.Fatal(err)
	}
	var plan executionmongo.MongoMySQLReversePlan
	if err := json.Unmarshal(planRaw, &plan); err != nil || plan.Kind != "mongodb-mysql-reverse-plan" ||
		plan.OriginalRunID != myMongoFixtureRun || !slices.Equal(plan.NewRunIDs, []string{mongoReverseNativeRun}) ||
		plan.NewDispatches != 1 || !plan.ProjectMetadataChanged || plan.Counts["run_dispatch_keys"] != 4 ||
		plan.Counts["run_nodes"] != 2 || plan.Counts["run_events"] != 4 || plan.Counts["run_artifacts"] != 3 ||
		bytes.Contains(planRaw, []byte(mongoReverseProjectName)) {
		t.Fatal("reverse plan did not describe the full typed MySQL history without exposing payloads")
	}
	if replay, err := f.reverseFence(t, migrationMongoReversePlan, intent, fenceSHA, f.client.source); err != nil || !bytes.Equal(replay, planRaw) {
		t.Fatalf("replayed reverse plan differs from the exact proven source: %v", err)
	}
	reader, _ := mongoMigrationFixtureClient(t, f.client.reader, f.intent.Candidate.Database)
	if result, err := executionmongo.ReadMongoMySQLReverseStageInput(t.Context(), reader, f.sourceReader, intent, fenceSHA,
		strings.Repeat("1", 64)); err == nil || len(result.Rows) != 0 {
		t.Fatal("typed source input escaped the operator's supplied digest")
	}
	input, err := executionmongo.ReadMongoMySQLReverseStageInput(t.Context(), reader, f.sourceReader, intent, fenceSHA, plan.SourceSHA256)
	if err != nil || !input.Plan.ProjectMetadataChanged || input.Plan.SourceSHA256 != plan.SourceSHA256 {
		t.Fatalf("exact reverse plan did not produce its typed stage input: %v", err)
	}
	checkMongoReverseFixtureRows(t, input.Rows)
	f.assertSourceFrozen(t)
}

func (f mysqlMongoHandoffFixture) grantReverseExportFixtureWriter(t *testing.T) {
	t.Helper()
	var privileges bson.A
	for _, collection := range []string{"execution_run_snapshots", "execution_run_entries", "execution_run_artifact_blobs",
		"execution_run_artifact_chunks", "execution_dispatch_commands", "execution_dispatch_keys"} {
		privileges = append(privileges, mongoHandoffFixturePrivilege(f.intent.Candidate.Database, collection, "insert", "update"))
	}
	roles := f.createRole(t, "fixture_mongo_reverse_history", privileges)
	account := f.intent.RuntimeAccount
	if err := f.admin.Client().Database(account.Database).RunCommand(t.Context(), bson.D{{Key: "grantRolesToUser", Value: account.User},
		{Key: "roles", Value: roles}, {Key: "writeConcern", Value: mongoHandoffFixtureMajority()}}).Err(); err != nil {
		t.Fatal("could not install fixture native history write privileges")
	}
}

func (f mysqlMongoHandoffFixture) writeReverseExportFixtureHistory(t *testing.T, runtime *mongo.Database, scenario string) {
	t.Helper()
	var workflow struct {
		Payload []byte `bson:"payload"`
	}
	if err := f.admin.Collection("execution_workflows").FindOne(t.Context(), bson.D{}).Decode(&workflow); err != nil {
		t.Fatal("could not read the exact original workflow fixture")
	}
	var definition domain.WorkflowDefinition
	if err := json.Unmarshal(workflow.Payload, &definition); err != nil {
		t.Fatal(err)
	}
	at := time.Date(2026, 10, 3, 10, 10, 10, 123456000, time.UTC)
	run := domain.Run{ID: mongoReverseNativeRun, WorkflowID: definition.ID, WorkflowSnapshot: definition, Status: "running",
		AdmissionState: "held", Revision: 1, CreatedAt: at, UpdatedAt: at,
		ExecutionContext: domain.TelemetryContext{ProjectID: myMongoFixtureProject, ResponsibleUserID: myMongoFixtureUser, ExecutionRunnerID: "reverse-fixture-runner"}}
	snapshot := bson.D{{Key: "_id", Value: run.ID}, {Key: "project_id", Value: myMongoFixtureProject},
		{Key: "parent_run_id", Value: ""}, {Key: "workspace_run_id", Value: ""}, {Key: "status", Value: run.Status},
		{Key: "lease", Value: bson.D{{Key: "owner", Value: ""}, {Key: "generation", Value: 1}, {Key: "until", Value: time.Time{}}}},
		{Key: "access", Value: bson.D{{Key: "kind", Value: ""}, {Key: "issue_id", Value: ""}, {Key: "responsible_user_id", Value: myMongoFixtureUser}, {Key: "version", Value: 1}}},
		{Key: "admission_state", Value: run.AdmissionState}, {Key: "admission_bucket", Value: "platform"},
		{Key: "payload", Value: mongoReverseFixtureJSON(t, run)}, {Key: "has_node_map", Value: false}, {Key: "has_event_list", Value: false},
		{Key: "node_count", Value: 0}, {Key: "event_count", Value: 0}, {Key: "artifact_count", Value: 0}, {Key: "write_revision", Value: run.Revision},
		{Key: "control", Value: bson.D{{Key: "cancel", Value: false}, {Key: "pause", Value: false}}},
		{Key: "timeline", Value: bson.D{{Key: "revision", Value: run.Revision}, {Key: "log", Value: int64(0)}, {Key: "telemetry", Value: int64(0)}}}}
	commandRun := run.ID
	if scenario == "deleted" {
		commandRun = "unconfirmed-runtime-deletion"
	}
	fingerprint := strings.Repeat("f", 64)
	command := bson.D{{Key: "_id", Value: bson.D{{Key: "project_id", Value: myMongoFixtureProject}, {Key: "key", Value: "native-runtime-key"}}},
		{Key: "fingerprint", Value: fingerprint}, {Key: "run_id", Value: commandRun}, {Key: "applied_at", Value: at.Truncate(time.Millisecond)}}
	session, err := runtime.Client().StartSession()
	if err != nil {
		t.Fatal(err)
	}
	defer session.EndSession(t.Context())
	if _, err := session.WithTransaction(t.Context(), func(ctx context.Context) (any, error) {
		for _, name := range []string{"execution_dispatch_commands", "execution_dispatch_keys"} {
			if _, err := runtime.Collection(name).InsertOne(ctx, command); err != nil {
				return nil, err
			}
		}
		if scenario == "deleted" {
			return nil, nil
		}
		return runtime.Collection("execution_run_snapshots").InsertOne(ctx, snapshot)
	}, options.Transaction().SetWriteConcern(writeconcern.Majority())); err != nil {
		t.Fatal("the authorized runtime login could not reserve its native Run")
	}
	if scenario == "deleted" {
		return
	}
	store, err := executionmongo.OpenRunsRepo(t.Context(), runtime)
	if err != nil {
		t.Fatalf("could not open the native Run repository: %v", err)
	}
	run, err = store.RunForDispatch(myMongoFixtureProject, "native-runtime-key", fingerprint)
	if err != nil || run.ID != mongoReverseNativeRun {
		t.Fatalf("normal native dispatch could not read its Run: %v", err)
	}
	node := &domain.NodeRun{NodeID: "review", Status: "succeeded", Attempt: 1,
		Approval: &domain.NodeApproval{UserID: myMongoFixtureUser, Login: "migration-member", Attempt: 1}}
	eventAt := at
	if scenario == "precision" {
		eventAt = eventAt.Add(time.Nanosecond)
	}
	run.Status = "succeeded"
	run.Nodes = map[string]*domain.NodeRun{node.NodeID: node}
	run.Events = []domain.RunEvent{{ID: "native-approval", RunID: run.ID, NodeID: node.NodeID, Type: "gate.approved", Message: "runtime approved", Timestamp: eventAt}}
	run.Logs = []domain.LogRecord{{ID: "native-log", Sequence: 7, Body: "runtime log", Context: domain.TelemetryContext{RunID: run.ID, NodeID: node.NodeID}}}
	run.Telemetry = []domain.TelemetryEvent{{ID: "native-telemetry", RunID: run.ID, Sequence: 9, NodeID: node.NodeID, Category: "verification", Name: "gate.approved"}}
	run.Artifacts = []domain.Artifact{{ID: "runtime-approval.bin", RunID: run.ID, NodeID: node.NodeID, Attempt: 1, Name: "runtime bytes",
		Path: "runtime-approval.bin", Content: string([]byte{0x0, 0xf7, 0x2a, 0x0}), MediaType: "application/octet-stream", CreatedAt: at}}
	if err := store.PutRun(run); err != nil {
		t.Fatalf("the authorized runtime could not settle the Run via the product repository: %v", err)
	}
	settled, err := store.RunForDispatch(myMongoFixtureProject, "native-runtime-key", fingerprint)
	if err != nil || settled.Status != "succeeded" || settled.ArtifactCount != 1 || settled.LogSequence != 7 || settled.TelemetrySequence != 9 {
		t.Fatalf("native product readback did not return the settled runtime record: %v", err)
	}
}

func mongoReverseFixtureJSON(t *testing.T, data any) []byte {
	t.Helper()
	packed, err := json.Marshal(data)
	if err != nil {
		t.Fatal(err)
	}
	return packed
}

func checkMongoReverseFixtureRows(t *testing.T, rows []executionstorage.MySQLReverseStageRow) {
	t.Helper()
	var seqs []int64
	var project, nativeNode, nativeLog, nativeTelemetry, nativeBlob bool
	for _, row := range rows {
		cell := func(name string) any { return row.Values[slices.Index(row.Columns, name)] }
		switch row.Table {
		case "projects":
			project = cell("name") == mongoReverseProjectName && bytes.Contains(cell("payload").(json.RawMessage), []byte(mongoReverseProjectName))
		case "run_events":
			if cell("run_id") == myMongoFixtureRun {
				seq := cell("seq").(int64)
				seqs = append(seqs, seq)
				if seq == 0 && cell("payload") != nil || seq == 2 && string(cell("payload").(json.RawMessage)) != "null" {
					t.Fatal("original SQL NULL and JSON null event identities changed")
				}
			}
		case "run_nodes":
			nativeNode = nativeNode || cell("run_id") == mongoReverseNativeRun && bytes.Contains(cell("payload").(json.RawMessage), []byte(`"approval"`))
		case "run_logs":
			nativeLog = nativeLog || cell("run_id") == mongoReverseNativeRun && cell("seq") == int64(7)
		case "run_telemetry":
			nativeTelemetry = nativeTelemetry || cell("run_id") == mongoReverseNativeRun && cell("seq") == int64(9)
		case "run_artifact_blob_chunks":
			nativeBlob = nativeBlob || cell("run_id") == mongoReverseNativeRun && cell("sequence") == int64(0) && bytes.Equal(cell("data").([]byte), []byte{0x0, 0xf7, 0x2a, 0x0})
		}
	}
	if !slices.Equal(seqs, []int64{0, 2, 6}) || !project || !nativeNode || !nativeLog || !nativeTelemetry || !nativeBlob {
		t.Fatal("typed reverse rows lost original sparse sequencing, runtime metadata, approval, cursors or artifact bytes")
	}
}
