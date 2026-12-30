// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

func TestMongoFixedDispatchBulkCommand(t *testing.T) {
	primary := executionReplicaPrimary{MaxWireVersion: 25, MaxBSONObjectSize: 16 << 20,
		MaxMessageSizeBytes: 48 << 20, MaxWriteBatchSize: 100000}
	capability := dispatchBulkSupport(primary)
	if capability == nil || !capability.enabled.Load() {
		t.Fatal("expected the MongoDB 8.0 capability")
	}
	legacy := primary
	legacy.MaxWireVersion--
	if dispatchBulkSupport(legacy) != nil || dispatchBulkSupport(executionReplicaPrimary{MaxWireVersion: 25}) != nil {
		t.Fatal("older or incomplete capability enabled bulk writes")
	}

	entries := []dispatchCommand{{RunID: "one"}, {RunID: "two"}}
	snapshots := []runSnapshot{{ID: "one"}, {ID: "two"}}
	history := []runEntry{{RunID: "one", Kind: nodeEntry, Payload: []byte("history")}}
	command := capability.command("execution", entries, snapshots, history)
	if command == nil {
		t.Fatal("small fixed dispatch group must fit")
	}
	for _, option := range []string{"ordered", "errorsOnly"} {
		if value, ok := command.Lookup(option).BooleanOK(); !ok || !value {
			t.Fatalf("missing bulk option %s", option)
		}
	}
	namespaceValues, err := command.Lookup("nsInfo").Array().Values()
	if err != nil {
		t.Fatal(err)
	}
	var namespaces []string
	for _, value := range namespaceValues {
		namespaces = append(namespaces, value.Document().Lookup("ns").StringValue())
	}
	if !slices.Equal(namespaces, []string{"execution." + dispatchCommands, "execution." + runSnapshots,
		"execution." + runEntries, "execution." + dispatchKeys}) {
		t.Fatalf("unexpected bulk namespaces: %v", namespaces)
	}
	operations, err := command.Lookup("ops").Array().Values()
	if err != nil {
		t.Fatal(err)
	}
	var order []int32
	for _, operation := range operations {
		order = append(order, operation.Document().Lookup("insert").Int32())
	}
	if !slices.Equal(order, []int32{0, 0, 1, 1, 2, 3, 3}) {
		t.Fatalf("unexpected bulk insert order: %v", order)
	}
	historyDoc := operations[4].Document().Lookup("document").Document()
	if _, ok := historyDoc.Lookup("_id").ObjectIDOK(); !ok || historyDoc.Lookup("run_id").StringValue() != "one" {
		t.Fatal("bulk history document lost its generated ObjectID or its run identity")
	}
	capability.maxCommandBytes = len(command) - 1
	if capability.command("execution", entries, snapshots, history) != nil {
		t.Fatal("oversized BSON command did not fall back before sending a write")
	}
	capability.maxCommandBytes++
	capability.maxOperations = len(order)
	if capability.command("execution", entries, snapshots, history) == nil {
		t.Fatal("an exactly bounded command was not accepted")
	}
	capability.maxOperations--
	if capability.command("execution", entries, snapshots, history) != nil {
		t.Fatal("oversized operation count did not fall back before sending a write")
	}
}

func TestMongoFixedDispatchBulkErrorSemantics(t *testing.T) {
	const commandCount, historyCount = 2, 5
	if err := (dispatchBulkWriteResult{Inserted: 3*commandCount + historyCount}).check(commandCount, historyCount); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		index int
		race  bool
	}{
		{1, true},  // immutable command key or run-ID reservation
		{2, false}, // first run snapshot
		{4, false}, // first run history entry
		{9, false}, // first derived dispatch key
	} {
		result := dispatchBulkWriteResult{Inserted: tc.index, Errors: 1}
		result.Cursor.Batch = []dispatchBulkWriteError{{Index: &tc.index, Code: 11000, Message: "duplicate key"}}
		err := result.check(commandCount, historyCount)
		if !mongo.IsDuplicateKeyError(err) || errors.Is(err, errWriteRace) != tc.race {
			t.Fatalf("duplicate at operation %d returned %v, retry=%t", tc.index, err, errors.Is(err, errWriteRace))
		}
		if tc.index == 2 && !strings.Contains(err.Error(), "insert initial MongoDB runs") {
			t.Fatalf("snapshot error lost its operation: %v", err)
		}
	}
	missingIndex := dispatchBulkWriteResult{Errors: 1}
	missingIndex.Cursor.Batch = []dispatchBulkWriteError{{Code: 11000}}
	if err := missingIndex.check(commandCount, historyCount); !mongo.IsDuplicateKeyError(err) || errors.Is(err, errWriteRace) {
		t.Fatalf("an unindexed duplicate must not be treated as a command reservation race: %v", err)
	}
	missingIndex.Cursor.Batch[0] = dispatchBulkWriteError{Code: 112, Labels: []string{"TransientTransactionError"}}
	if err := missingIndex.check(commandCount, historyCount); !mongoErrorLabel(err, "TransientTransactionError") {
		t.Fatalf("write conflict lost its transaction label: %v", err)
	}
	for _, tc := range []struct {
		err         mongo.CommandError
		unsupported bool
	}{
		{mongo.CommandError{Code: 59}, true},
		{mongo.CommandError{Code: 115}, true},
		{mongo.CommandError{Code: 40415, Message: "unknown field 'bulkWrite.errorsOnly'"}, true},
		{mongo.CommandError{Code: 40415, Message: "unknown field 'bulkWrite.ops'"}, false},
		{mongo.CommandError{Code: 13}, false},
		{mongo.CommandError{Code: 59, Labels: []string{"UnknownTransactionCommitResult"}}, false},
		{mongo.CommandError{Code: 115, Labels: []string{"TransientTransactionError"}}, false},
	} {
		if dispatchBulkUnsupported(tc.err) != tc.unsupported {
			t.Errorf("wrong fallback classification for %+v", tc.err)
		}
	}
}

func TestMongoFixedDispatchBulkTransactionFailures(t *testing.T) {
	if os.Getenv("MANTIS_EXECUTION_TEST_MONGODB_FAULTS") != "1" {
		t.Skip("enable only for the isolated replica-set fixture with enableTestCommands")
	}
	var armed atomic.Bool
	var bulks, inserts, commits, aborts atomic.Int32
	monitor := &event.CommandMonitor{Started: func(_ context.Context, cmd *event.CommandStartedEvent) {
		if !armed.Load() {
			return
		}
		switch cmd.CommandName {
		case "bulkWrite":
			bulks.Add(1)
		case "insert":
			inserts.Add(1)
		case "commitTransaction":
			commits.Add(1)
		case "abortTransaction":
			aborts.Add(1)
		}
	}}
	f := newMongoFixedTargetFixture(t, monitor)
	if f.runs.fixedDispatchBulk == nil {
		t.Skip("requires a MongoDB 8.0 primary with bulkWrite capability")
	}
	const project, runner = "bulk-failure-project", "bulk-failure-runner"
	const owner int64 = 51
	f.project(t, project, owner)
	f.runner(t, runner, owner, 0)
	f.share(t, runner, owner, project)
	admin := f.runs.db.Client().Database("admin")
	var committed int64

	for _, tc := range []struct {
		name          string
		command       string
		fault         bson.E
		labels        []string
		wantBulks     int32
		wantInserts   int32
		wantCommits   int32
		wantCallbacks int
		wantEnabled   bool
		wantDenied    bool
	}{
		{name: "unsupported_primary", command: "bulkWrite", fault: bson.E{Key: "errorCode", Value: 59},
			wantBulks: 1, wantInserts: 4, wantCommits: 1, wantCallbacks: 2},
		{name: "permission_denied", command: "bulkWrite", fault: bson.E{Key: "errorCode", Value: 13},
			wantBulks: 1, wantCallbacks: 1, wantEnabled: true, wantDenied: true},
		{name: "transient_insert", command: "bulkWrite", fault: bson.E{Key: "errorCode", Value: 112},
			labels: []string{"TransientTransactionError"}, wantBulks: 2, wantCommits: 1, wantCallbacks: 2, wantEnabled: true},
		{name: "lost_commit_reply", command: "commitTransaction", fault: bson.E{Key: "closeConnection", Value: true},
			wantBulks: 1, wantCommits: 2, wantCallbacks: 1, wantEnabled: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f.runs.fixedDispatchBulk.enabled.Store(true)
			bulks.Store(0)
			inserts.Store(0)
			commits.Store(0)
			aborts.Store(0)
			data := bson.D{{Key: "failCommands", Value: bson.A{tc.command}}, tc.fault}
			if len(tc.labels) != 0 {
				data = append(data, bson.E{Key: "errorLabels", Value: tc.labels})
			}
			failpoint := bson.D{{Key: "configureFailPoint", Value: "failCommand"},
				{Key: "mode", Value: bson.D{{Key: "times", Value: 1}}}, {Key: "data", Value: data}}
			if err := admin.RunCommand(f.ctx, failpoint).Err(); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				if err := admin.RunCommand(ctx, bson.D{{Key: "configureFailPoint", Value: "failCommand"}, {Key: "mode", Value: "off"}}).Err(); err != nil {
					t.Error(err)
				}
			})

			group := []*fixedDispatchRequest{
				testFixedDispatchRequest(f.ctx, project, tc.name+"-a", tc.name+"-a", runner, owner),
				testFixedDispatchRequest(f.ctx, project, tc.name+"-b", tc.name+"-b", runner, owner),
			}
			var callbacks int
			armed.Store(true)
			results, err := dispatchTransaction(f.ctx, f.runs.db.Client(), func(tx context.Context) ([]dispatchResult, error) {
				callbacks++
				return f.runs.applyFixedDispatchGroup(tx, group)
			})
			armed.Store(false)
			if tc.wantDenied {
				var denied mongo.CommandError
				if len(results) != 0 || !errors.As(err, &denied) || denied.Code != 13 {
					t.Fatalf("permission failure did not surface: results=%d err=%v", len(results), err)
				}
			} else {
				if err != nil || len(results) != len(group) {
					t.Fatalf("dispatch group did not commit: results=%d err=%v", len(results), err)
				}
				for i, result := range results {
					if !result.created || result.run.ID != group[i].run.ID {
						t.Fatalf("dispatch group member %d changed identity or failed to create", i)
					}
				}
				committed += int64(len(results))
			}
			if bulks.Load() != tc.wantBulks || inserts.Load() != tc.wantInserts || commits.Load() < tc.wantCommits ||
				callbacks != tc.wantCallbacks || f.runs.fixedDispatchBulk.enabled.Load() != tc.wantEnabled {
				t.Fatalf("bulk=%d inserts=%d commits=%d callbacks=%d enabled=%t",
					bulks.Load(), inserts.Load(), commits.Load(), callbacks, f.runs.fixedDispatchBulk.enabled.Load())
			}
			if tc.command == "bulkWrite" && aborts.Load() == 0 {
				t.Fatal("failed bulk transaction did not abort")
			}
			for _, collection := range []string{dispatchCommands, runSnapshots, dispatchKeys} {
				requireCount(t, f.ctx, f.runs.db.Collection(collection), bson.D{}, committed)
			}
		})
	}
}

func TestMongoFixedDispatchBulkDerivedKeyDuplicateRollsBack(t *testing.T) {
	f := newMongoFixedTargetFixture(t, nil)
	if f.runs.fixedDispatchBulk == nil {
		t.Skip("requires a MongoDB 8.0 primary with bulkWrite capability")
	}
	const project, runner = "bulk-duplicate-project", "bulk-duplicate-runner"
	const owner int64 = 81
	f.project(t, project, owner)
	f.runner(t, runner, owner, 0)
	f.share(t, runner, owner, project)
	group := []*fixedDispatchRequest{
		testFixedDispatchRequest(f.ctx, project, "derived-duplicate-a", "derived-duplicate-a", runner, owner),
		testFixedDispatchRequest(f.ctx, project, "derived-duplicate-b", "derived-duplicate-b", runner, owner),
	}
	// An inconsistent derived key is not a command reservation. It must fail
	// the last insert namespace and roll back the preceding three namespaces.
	if _, err := f.runs.db.Collection(dispatchKeys).InsertOne(f.ctx, group[0].entry); err != nil {
		t.Fatal(err)
	}
	var callbacks int
	results, err := dispatchTransaction(f.ctx, f.runs.db.Client(), func(tx context.Context) ([]dispatchResult, error) {
		callbacks++
		return f.runs.applyFixedDispatchGroup(tx, group)
	})
	if len(results) != 0 || !mongo.IsDuplicateKeyError(err) || errors.Is(err, errWriteRace) ||
		callbacks != 1 || !f.runs.fixedDispatchBulk.enabled.Load() {
		t.Fatalf("derived-key duplicate was not a terminal insert failure: results=%d callbacks=%d err=%v", len(results), callbacks, err)
	}
	for _, collection := range []string{dispatchCommands, runSnapshots, runEntries, admissionGates} {
		requireCount(t, f.ctx, f.runs.db.Collection(collection), bson.D{}, 0)
	}
	requireCount(t, f.ctx, f.runs.db.Collection(dispatchKeys), idFilter(group[0].entry.ID), 1)
	requireCount(t, f.ctx, f.runs.db.Collection(dispatchKeys), bson.D{}, 1)
}
