// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"slices"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/hub/storage"
)

// TestMongoRunnerControlLookupDoesNotCommit checks both the first attempt and a
// replay before the control path can call the execution platform.
func TestMongoRunnerControlLookupDoesNotCommit(t *testing.T) {
	in := storage.RunnerControlCommand{Project: claimProject.Project, RequestID: "dispatch-1", Action: "cancel", ControlRequestID: "cancel-1"}
	for _, tc := range []struct {
		name  string
		found bool
	}{{"new control request", false}, {"saved cancellation", true}} {
		t.Run(tc.name, func(t *testing.T) {
			// given
			want, receipt := runnerControlReadFixture(t, in, tc.found)
			store, commands := mockTaskStore(t,
				findTasksReply(credentialCollection, bson.M{"actor": "owner", "channel": "both"}),
				findTasksReply(agentCollection, bson.M{"owner": true}),
				findTasksReply(projectCollection, projectState{ID: keyForProject(claimProject)}),
				receipt,
				bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: 50}, {Key: "errmsg", Value: "fixture cannot confirm a new commit"}},
			)
			store.writeAdmission = true

			// when
			actual, found, err := store.ReadRunnerControlReceipt(t.Context(), claimProject.Tenant, "fixture-owner", in)

			// then
			var names []string
			for _, command := range *commands {
				names = append(names, command.CommandName)
			}
			if err != nil || found != tc.found || actual.Key != want.Key || actual.CancelRequested != want.CancelRequested {
				t.Fatalf("expected original dispatch or a clean miss: %+v, found=%t (%v), commands=%v", actual, found, err, names)
			}
			if !slices.Equal(names, []string{"find", "find", "find", "find", "abortTransaction"}) {
				t.Fatalf("expected only snapshot reads and cleanup, got %v", names)
			}
		})
	}
}

// runnerControlReadFixture records a valid acknowledgement using the shared
// receipt encoder so the replay exercises the production decoder.
func runnerControlReadFixture(t *testing.T, in storage.RunnerControlCommand, found bool) (storage.Dispatch, bson.D) {
	t.Helper()
	if !found {
		return storage.Dispatch{}, findTasksReply(receiptCollection)
	}
	binding := runnerFixtureBinding()
	want := storage.Dispatch{Key: storage.KeyedDispatchPrefix + digestCredential("runner-control"), TaskID: "task-a",
		Status: "submitting", Attempt: 1, CancelRequested: true, Target: &binding.Value}
	seed, commands := mockTaskStore(t, findTasksReply(receiptCollection), mongoWriteAccepted())
	if _, err := in.Record(t.Context(), credentialReceipts{seed, claimProject.Tenant}, func() (storage.Dispatch, error) {
		return want, nil
	}); err != nil {
		t.Fatal(err)
	}
	row := handoffReceiptFromInsert[taskResultReceipt](t, (*commands)[1].Command)
	return want, findTasksReply(receiptCollection, row)
}
