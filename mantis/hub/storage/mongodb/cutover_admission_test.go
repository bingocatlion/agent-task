// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"errors"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/hub/storage"
)

func TestMongoAdmission_RejectsProjectCreationWhenTenantIsFrozen(t *testing.T) {
	// given
	key := storage.ProjectKey{Tenant: "team", Project: "archive"}
	store, commands := mockTaskStore(t, bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: 0}},
		findTasksReply("tenant_write_lanes", bson.D{{Key: "_id", Value: bson.D{{Key: "tenant", Value: key.Tenant}, {Key: "lane", Value: 0}}},
			{Key: "phase", Value: "frozen"}, {Key: "epoch", Value: 2}, {Key: "operation", Value: "move"}}), bson.D{{Key: "ok", Value: 1}})
	store.writeAdmission = true

	// when
	_, err := store.CreateRuntimeProject(t.Context(), key, "fixture-owner-credential", "done")

	// then
	var fault *storage.TaskClaimError
	if !errors.As(err, &fault) || fault.Code != "STORAGE_FROZEN" {
		t.Fatalf("expected STORAGE_FROZEN, got %v", err)
	}
	if len(*commands) != 3 || (*commands)[0].CommandName != "update" ||
		(*commands)[0].Command.Lookup("update").StringValue() != "tenant_write_lanes" ||
		(*commands)[2].CommandName != "abortTransaction" {
		t.Fatalf("frozen tenant did not fence the business transaction before any project write: %+v", *commands)
	}
}

func TestMongoFreeze_RollsBackAdmissionWhenAnAgentStillHoldsATask(t *testing.T) {
	// given
	tenant := "team"
	task := bson.D{{Key: "_id", Value: taskID{Scope: projectID{Tenant: tenant, Project: "delivery"}, Task: "held"}}}
	replies := []bson.D{
		findTasksReply(credentialCollection, bson.D{{Key: "actor", Value: "owner"}, {Key: "channel", Value: "both"}}),
		findTasksReply(agentCollection, bson.D{{Key: "owner", Value: true}}),
		findTasksReply(tenantWriteCollection, mongoWriteLanesFixture(tenant, tenantWriteOpen, 1, "")...),
		bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: tenantWriteLanes}, {Key: "nModified", Value: tenantWriteLanes}},
		findTasksReply(taskCollection, task), bson.D{{Key: "ok", Value: 1}},
	}
	store, commands := mockTaskStore(t, replies...)
	store.writeAdmission = true

	// when
	result, err := store.BeginTenantWriteFreeze(t.Context(), tenant, "fixture-owner", "cutover-1", 1)

	// then
	var domain *storage.TaskClaimError
	if !errors.As(err, &domain) || domain.Code != "CONFLICT" || result.Phase != "" {
		t.Fatalf("busy source should not freeze: %+v %v", result, err)
	}
	if len(*commands) != 6 || (*commands)[3].CommandName != "update" ||
		(*commands)[4].Command.Lookup("find").StringValue() != taskCollection || (*commands)[5].CommandName != "abortTransaction" {
		t.Fatalf("all write lanes must be fenced before inspecting live tasks, then rolled back: %+v", *commands)
	}
}

func mongoWriteLanesFixture(tenant, phase string, epoch int64, operation string) []any {
	rows := make([]any, 0, tenantWriteLanes)
	for lane := range tenantWriteLanes {
		rows = append(rows, mongoWriteLane{ID: mongoWriteLaneID{Tenant: tenant, Lane: lane},
			Phase: phase, Epoch: epoch, Operation: operation})
	}
	return rows
}

func TestMongoAdmission_SharesTheMajorityTransactionWithTheBusinessWrite(t *testing.T) {
	// given
	scope := projectID{Tenant: "team", Project: "delivery"}
	store, commands := mockTaskStore(t,
		bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: 1}, {Key: "nModified", Value: 1}},
		bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: 1}}, bson.D{{Key: "ok", Value: 1}})
	store.writeAdmission = true

	// when
	written, err := runTenantMutation(t.Context(), store, scope, "change-task", func(ctx context.Context) (bool, error) {
		_, err := store.db.Collection(taskCollection).InsertOne(ctx, bson.D{{Key: "_id", Value: taskID{Scope: scope, Task: "queued"}}})
		return err == nil, err
	})

	// then
	if err != nil || !written || len(*commands) != 3 {
		t.Fatalf("admitted write did not commit: %t %v", written, err)
	}
	admission, business, commit := (*commands)[0].Command, (*commands)[1].Command, (*commands)[2].Command
	if admission.Lookup("update").StringValue() != tenantWriteCollection || business.Lookup("insert").StringValue() != taskCollection ||
		admission.Lookup("txnNumber").Int64() != business.Lookup("txnNumber").Int64() ||
		admission.Lookup("txnNumber").Int64() != commit.Lookup("txnNumber").Int64() ||
		admission.Lookup("readConcern", "level").StringValue() != "snapshot" || commit.Lookup("writeConcern", "w").StringValue() != "majority" {
		t.Fatal("write admission and state change must share a snapshot/majority transaction")
	}
}

func TestMongoFreeze_EpochRejectsDelayedBeginAfterThaw(t *testing.T) {
	// given
	open := tenantWriteState{TenantWriteFreeze: TenantWriteFreeze{Tenant: "team", Phase: tenantWriteOpen, Epoch: 1}}
	frozen, changed, err := nextTenantWriteState(open, "move", 1, true)
	if err != nil || !changed || frozen.Phase != tenantWriteFrozen || frozen.Epoch != 2 {
		t.Fatalf("unexpected freeze transition: %+v %t %v", frozen, changed, err)
	}
	thawed, changed, err := nextTenantWriteState(frozen, "move", 2, false)
	if err != nil || !changed || thawed.Phase != tenantWriteOpen || thawed.Epoch != 3 {
		t.Fatalf("unexpected thaw transition: %+v %t %v", thawed, changed, err)
	}

	// when
	_, changed, err = nextTenantWriteState(thawed, "move", 1, true)

	// then
	var domain *storage.TaskClaimError
	if changed || !errors.As(err, &domain) || domain.Code != "VERSION_CONFLICT" {
		t.Fatalf("an old freeze request must stay fenced after thaw: %t %v", changed, err)
	}
}

func TestMongoContendedReceiptPinsAuthorityAndResultWithoutTransaction(t *testing.T) {
	ctx := t.Context()
	key := receiptID{Scope: keyForProject(claimProject), Principal: "agent", Kind: handoffKind, Request: "contention"}
	token := findTasksReply(credentialCollection, credentialAuthority{
		Actor: key.Principal, Project: claimProject.Project, Channel: "both", Expires: claimTime.Add(time.Hour),
	})
	snapshot := bson.Timestamp{T: 123, I: 4}
	token[1].Value = append(token[1].Value.(bson.D), bson.E{Key: "atClusterTime", Value: snapshot})
	fp := digestCredential("fixture-handoff")
	project := projectState{ID: key.Scope, EventCursor: 7, LeaseClock: claimTime}
	store, commands := mockTaskStore(t, token, findTasksReply(agentCollection, bson.M{"name": "Worker"}),
		findTasksReply(grantCollection, bson.M{"scope": "write"}), findTasksReply(projectCollection, project),
		findTasksReply(receiptCollection, taskResultReceipt{ID: key, Fingerprint: fp, Count: 1, Body: []byte(`"review"`)}))

	result, found, err := lookupTenantMutationReceipt(ctx, store, func(ctx context.Context) (string, error) {
		if _, _, _, err := store.fenceWorkerProject(ctx, claimProject, "fixture-worker"); err != nil {
			return "", err
		}
		result, found, err := readTaskResultReceipt[string](ctx, store, key, fp)
		if err == nil && !found {
			err = errMutationReceiptUnconfirmed
		}
		return result, err
	})
	if err != nil || !found || result != "review" {
		t.Fatalf("could not confirm the handoff: %q found=%t (%v)", result, found, err)
	}
	for i, entry := range *commands {
		cmd := entry.Command
		if entry.CommandName != "find" || cmd.Lookup("autocommit").Type != 0 ||
			cmd.Lookup("readConcern", "level").StringValue() != "snapshot" {
			t.Fatalf("receipt read %d used a transaction or write: %s", i, entry.CommandName)
		}
		if i > 0 {
			tick, increment, ok := cmd.Lookup("readConcern", "atClusterTime").TimestampOK()
			if !ok || tick != snapshot.T || increment != snapshot.I {
				t.Fatalf("receipt read %d changed the authority snapshot", i)
			}
		}
	}
	if len(*commands) != 5 {
		t.Fatalf("expected current authority and the original receipt, got %d commands", len(*commands))
	}
}
