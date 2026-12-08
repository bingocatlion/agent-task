// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// TestMongoRuntimeAuthenticationPinsMajoritySnapshot checks that the credential,
// identity and grant are read at the same majority-committed timestamp.
func TestMongoRuntimeAuthenticationPinsMajoritySnapshot(t *testing.T) {
	// given
	const principal = "snapshot-agent"
	snapshot := bson.Timestamp{T: 123, I: 4}
	token := findTasksReply(credentialCollection, credentialAuthority{Actor: principal, Project: claimProject.Project, Channel: "both"})
	token[1].Value = append(token[1].Value.(bson.D), bson.E{Key: "atClusterTime", Value: snapshot})
	store, commands := mockTaskStore(t, token,
		findTasksReply(agentCollection, bson.M{"name": "Snapshot Agent"}),
		findTasksReply(grantCollection, bson.M{"scope": "write"}),
		bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: 50}, {Key: "errmsg", Value: "unexpected commit"}},
	)

	// when
	actor, err := store.AuthenticateRuntime(t.Context(), claimProject.Tenant, "fixture-worker")

	// then
	if err != nil || actor.ID != principal || actor.Project != claimProject.Project || actor.Scope != "write" {
		t.Fatalf("could not authenticate from a committed snapshot: %+v (%v)", actor, err)
	}
	if len(*commands) != 3 {
		t.Fatalf("expected three reads without a transaction commit, got %d commands", len(*commands))
	}
	for i, operation := range *commands {
		command := operation.Command
		if operation.CommandName != "find" || command.Lookup("autocommit").Type != 0 ||
			command.Lookup("readConcern", "level").StringValue() != "snapshot" {
			t.Fatalf("unexpected snapshot command %d: %s", i, operation.CommandName)
		}
		if i > 0 {
			timestamp, increment := command.Lookup("readConcern", "atClusterTime").Timestamp()
			if timestamp != snapshot.T || increment != snapshot.I {
				t.Fatalf("command %d changed the snapshot timestamp", i)
			}
		}
	}
}
