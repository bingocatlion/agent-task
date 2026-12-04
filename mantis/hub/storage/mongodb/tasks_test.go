// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"errors"
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/drivertest"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/xoptions"
	"mantis.local/mantis/hub/storage"
)

func TestCreateTasksCommitsDependenciesEventsAndReceiptTogether(t *testing.T) {
	project := storage.ProjectKey{Tenant: "team", Project: "demo"}
	input := storage.RuntimeTaskBatch{TaskAccess: storage.TaskAccess{ProjectKey: project, Credential: "fixture-token"},
		RequestID: "request", InputSHA256: strings.Repeat("a", 64), Drafts: []storage.RuntimeTaskDraft{
			{Ref: "first", Title: "First"}, {Ref: "second", Title: "Second", DependsRefs: []string{"first"}},
		}}
	store, commands := mockTaskStore(t,
		bson.D{{Key: "ok", Value: 1}, {Key: "value", Value: bson.D{{Key: "actor", Value: "owner"}, {Key: "channel", Value: "both"}}}},
		bson.D{{Key: "ok", Value: 1}, {Key: "value", Value: bson.D{{Key: "owner", Value: true}}}},
		bson.D{{Key: "ok", Value: 1}, {Key: "value", Value: bson.D{{Key: "unblock_on", Value: "done"}, {Key: "event_cursor", Value: 10}}}},
		findTasksReply("command_receipts"),
		bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: 1}, {Key: "nModified", Value: 1}},
		bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: 2}},
		bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: 1}},
		bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: 2}},
		bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: 2}},
		bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: 1}},
		bson.D{{Key: "ok", Value: 1}},
	)
	result, err := store.CreateRuntimeTasks(t.Context(), input)
	if err != nil || len(result) != 2 || len(result[1].Dependencies) != 1 || result[1].Dependencies[0].ID != result[0].ID {
		names := make([]string, 0, len(*commands))
		for _, command := range *commands {
			names = append(names, command.CommandName)
		}
		t.Fatalf("batch and dependency were not returned: %+v, %v after %v", result, err, names)
	}
	want := []string{"findAndModify", "findAndModify", "findAndModify", "find", "update", "insert", "insert", "insert", "insert", "insert", "commitTransaction"}
	if len(*commands) != len(want) {
		t.Fatalf("expected %d actions in the transaction, got %d", len(want), len(*commands))
	}
	for i, name := range want {
		cmd := (*commands)[i]
		if cmd.CommandName != name || cmd.Command.Lookup("txnNumber").Int64() != (*commands)[0].Command.Lookup("txnNumber").Int64() ||
			cmd.Command.Lookup("autocommit").Boolean() {
			t.Fatalf("operation %d was not part of the expected transaction: %s", i, cmd.CommandName)
		}
	}
	if (*commands)[0].Command.Lookup("readConcern", "level").StringValue() != "snapshot" ||
		(*commands)[10].Command.Lookup("writeConcern", "w").StringValue() != "majority" {
		t.Fatal("the batch was not submitted with snapshot/majority")
	}
	for i, name := range []string{taskCollection, dependencyCollection, eventCollection, receiptItemCollection, receiptCollection} {
		if (*commands)[5+i].Command.Lookup("insert").StringValue() != name {
			t.Fatalf("writes did not include %s", name)
		}
	}
	documents, err := (*commands)[5].Command.Lookup("documents").Array().Values()
	if err != nil || len(documents) != 2 {
		t.Fatal("expected two distinct task documents")
	}
	for _, document := range documents {
		id := document.Document().Lookup("_id").Document()
		if id.Lookup("tenant").StringValue() != project.Tenant || id.Lookup("project").StringValue() != project.Project {
			t.Fatal("task identifier must carry its tenant and project")
		}
	}
}

func TestTaskReceiptReplayPreservesOriginalResult(t *testing.T) {
	key := storage.ProjectKey{Tenant: "team", Project: "demo"}
	in := storage.RuntimeTaskBatch{TaskAccess: storage.TaskAccess{ProjectKey: key, Credential: "fixture-token"},
		RequestID: "create", InputSHA256: strings.Repeat("b", 64), Drafts: []storage.RuntimeTaskDraft{{Ref: "first", Title: "First"}}}
	id := receiptID{Scope: keyForProject(key), Principal: "owner", Kind: "create-task", Request: in.RequestID}
	before := []bson.D{
		bson.D{{Key: "ok", Value: 1}, {Key: "value", Value: bson.D{{Key: "actor", Value: "owner"}, {Key: "channel", Value: "both"}}}},
		bson.D{{Key: "ok", Value: 1}, {Key: "value", Value: bson.D{{Key: "owner", Value: true}}}},
		bson.D{{Key: "ok", Value: 1}, {Key: "value", Value: bson.D{{Key: "event_cursor", Value: 12}}}},
		findTasksReply(receiptCollection, taskReceipt{ID: id, Fingerprint: in.InputSHA256, Count: 1}),
	}
	store, commands := mockTaskStore(t, append(before, findTasksReply(receiptItemCollection, receiptItem{
		ID: receiptItemID{Receipt: id}, Value: storage.RuntimeTask{ID: "original", Version: 1},
	}), bson.D{{Key: "ok", Value: 1}})...)
	out, err := store.CreateRuntimeTasks(t.Context(), in)
	if err != nil || len(out) != 1 || out[0].ID != "original" {
		t.Fatalf("original receipt was not returned: %+v, %v", out, err)
	}
	for _, command := range *commands {
		if command.CommandName == "insert" || command.CommandName == "update" {
			t.Fatal("receipt replay appended business state")
		}
	}
	in.InputSHA256 = strings.Repeat("c", 64)
	conflicting, _ := mockTaskStore(t, append(before, bson.D{{Key: "ok", Value: 1}})...)
	_, err = conflicting.CreateRuntimeTasks(t.Context(), in)
	var fault *storage.TaskClaimError
	if !errors.As(err, &fault) || fault.Code != "CONFLICT" {
		t.Fatalf("expected different input to conflict: %v", err)
	}
}

func TestCommitFailureDoesNotReportAnUnconfirmedTask(t *testing.T) {
	key := storage.ProjectKey{Tenant: "team", Project: "demo"}
	in := storage.RuntimeTaskBatch{TaskAccess: storage.TaskAccess{ProjectKey: key, Credential: "fixture-token"},
		RequestID: "write-once", InputSHA256: strings.Repeat("b", 64), Drafts: []storage.RuntimeTaskDraft{{Ref: "first", Title: "First"}}}
	success := bson.D{{Key: "ok", Value: 1}}
	inserted := bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: 1}}
	staged := []bson.D{
		bson.D{{Key: "ok", Value: 1}, {Key: "value", Value: bson.D{{Key: "actor", Value: "owner"}, {Key: "channel", Value: "both"}}}},
		bson.D{{Key: "ok", Value: 1}, {Key: "value", Value: bson.D{{Key: "owner", Value: true}}}},
		bson.D{{Key: "ok", Value: 1}, {Key: "value", Value: bson.D{{Key: "unblock_on", Value: "done"}}}},
		findTasksReply(receiptCollection),
		inserted, inserted, inserted, inserted,
	}
	t.Run("receipt rejected", func(t *testing.T) {
		store, commands := mockTaskStore(t, append(staged, bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: 121}, {Key: "errmsg", Value: "injected receipt failure"}}, success)...)
		out, err := store.CreateRuntimeTasks(t.Context(), in)
		if err == nil || len(out) != 0 || (*commands)[len(*commands)-1].CommandName != "abortTransaction" {
			t.Fatalf("a rejected receipt must abort the batch without exposing a result: %v, %v", out, err)
		}
	})
	t.Run("commit reply lost", func(t *testing.T) {
		unknown := bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: 50}, {Key: "errmsg", Value: "injected unknown commit"},
			{Key: "errorLabels", Value: bson.A{"UnknownTransactionCommitResult"}}}
		store, _ := mockTaskStore(t, append(staged, inserted, unknown)...)
		out, err := store.CreateRuntimeTasks(t.Context(), in)
		var fault *storage.TaskClaimError
		if !errors.As(err, &fault) || fault.Code != "COMMIT_UNKNOWN" || len(out) != 0 {
			t.Fatalf("uncertain commit must preserve the request for reconciliation: %v, %v", out, err)
		}
	})
}

func TestProjectEventPageUsesScopedCursorAndLimit(t *testing.T) {
	key := storage.ProjectKey{Tenant: "team", Project: "demo"}
	store, commands := mockTaskStore(t,
		bson.D{{Key: "ok", Value: 1}, {Key: "value", Value: bson.M{"actor": "owner", "channel": "both"}}},
		bson.D{{Key: "ok", Value: 1}, {Key: "value", Value: bson.M{"owner": true}}},
		findTasksReply(projectCollection, projectState{ID: keyForProject(key), EventCursor: 8}),
		findTasksReply(eventCollection, eventDocument{ID: eventID{Scope: keyForProject(key), Cursor: 7}, Value: storage.RuntimeProjectEvent{Cursor: 7}}),
		bson.D{{Key: "ok", Value: 1}},
	)
	page, err := store.ReadRuntimeProjectEvents(t.Context(), key, "fixture-token", 6, true)
	if err != nil || page.Next != 7 || len(page.Items) != 1 || page.Items[0].Cursor != 7 {
		t.Fatalf("unexpected cursor page: %+v, %v", page, err)
	}
	query := (*commands)[3].Command
	if (*commands)[0].CommandName != "findAndModify" || (*commands)[1].CommandName != "findAndModify" ||
		query.Lookup("filter", "_id.tenant").StringValue() != key.Tenant || query.Lookup("filter", "_id.project").StringValue() != key.Project ||
		query.Lookup("filter", "_id.cursor", "$gt").AsInt64() != 6 || query.Lookup("limit").AsInt64() != storage.ProjectEventPageSize {
		t.Fatal("event page did not use its scoped cursor and bounded limit")
	}
}

func TestRevocationAndTaskWriteShareAgentIdentity(t *testing.T) {
	ownerToken := bson.D{{Key: "ok", Value: 1}, {Key: "value", Value: bson.D{{Key: "actor", Value: "owner"}, {Key: "channel", Value: "both"}}}}
	owner := bson.D{{Key: "ok", Value: 1}, {Key: "value", Value: bson.D{{Key: "owner", Value: true}}}}
	success := bson.D{{Key: "ok", Value: 1}}
	agent := managedAgent{ID: agentID{Tenant: "team", Actor: "agent-1"}, Home: "demo", Active: true, Generation: 1}
	project := projectState{ID: keyForProject(claimProject), EventCursor: 7, LeaseClock: claimTime}
	ok := mongoWriteAccepted()
	revoker, revoked := mockTaskStore(t, ownerToken, owner, reflectMongoValue(agent), reflectMongoValue(project), ok, ok, ok, ok, ok, success)
	if err := revoker.RevokeRuntimeAgent(t.Context(), "team", "owner-fixture", "agent-1"); err != nil {
		t.Fatal(err)
	}
	updates, err := (*revoked)[6].Command.Lookup("updates").Array().Values()
	if err != nil || len(updates) != 1 || updates[0].Document().Lookup("u", "$set", "active").Boolean() {
		t.Fatal("revocation must close the identity")
	}
	if (*revoked)[4].Command.Lookup("update").StringValue() != credentialCollection ||
		(*revoked)[5].Command.Lookup("update").StringValue() != grantCollection ||
		(*revoked)[9].CommandName != "commitTransaction" {
		t.Fatal("Agent revocation must invalidate tokens and recovery epochs in its transaction")
	}
	workerToken := bson.D{{Key: "ok", Value: 1}, {Key: "value", Value: bson.D{{Key: "actor", Value: "agent-1"},
		{Key: "project", Value: "demo"}, {Key: "channel", Value: "both"}}}}
	store, write := mockTaskStore(t, workerToken, bson.D{{Key: "ok", Value: 1}, {Key: "value", Value: nil}}, success)
	input := storage.RuntimeTaskBatch{TaskAccess: storage.TaskAccess{ProjectKey: storage.ProjectKey{Tenant: "team", Project: "demo"}, Credential: "secret-fixture"},
		RequestID: "revoked", InputSHA256: strings.Repeat("b", 64), Drafts: []storage.RuntimeTaskDraft{{Ref: "first", Title: "First"}}}
	_, err = store.CreateRuntimeTasks(t.Context(), input)
	var fault *storage.TaskClaimError
	if !errors.As(err, &fault) || fault.Code != "UNAUTHORIZED" || (*write)[2].CommandName != "abortTransaction" {
		t.Fatalf("revoked Agent wrote or read a receipt: %v", err)
	}
	identity := (*write)[1].Command.Lookup("query", "_id").Document()
	if string(identity) != string(updates[0].Document().Lookup("q", "_id").Document()) || !(*write)[1].Command.Lookup("query", "active").Boolean() {
		t.Fatal("the command fence and revocation must target the same active identity")
	}
}

func mockTaskStore(t *testing.T, replies ...bson.D) (*Store, *[]event.CommandStartedEvent) {
	t.Helper()
	var commands []event.CommandStartedEvent
	config := options.Client().SetMonitor(&event.CommandMonitor{Started: func(_ context.Context, cmd *event.CommandStartedEvent) {
		commands = append(commands, *cmd)
	}})
	deployment := drivertest.NewMockDeployment(append(replies, bson.D{{Key: "ok", Value: 1}})...)
	if err := xoptions.SetInternalClientOptions(config, "deployment", deployment); err != nil {
		t.Fatal(err)
	}
	client, err := mongo.Connect(config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Disconnect(context.Background()) })
	return &Store{db: client.Database("mantis")}, &commands
}

func findTasksReply(collection string, entries ...any) bson.D {
	return bson.D{{Key: "ok", Value: 1}, {Key: "cursor", Value: bson.D{
		{Key: "id", Value: int64(0)}, {Key: "ns", Value: "mantis." + collection}, {Key: "firstBatch", Value: append(bson.A{}, entries...)},
	}}}
}
