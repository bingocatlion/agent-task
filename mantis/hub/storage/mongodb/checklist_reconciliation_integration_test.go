//go:build mongodb_integration

// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/openspecfile/codec"
)

func verifyMongoChecklistImportReconciliation(t *testing.T, writer, peer *Store) {
	// given
	t.Helper()
	ctx := t.Context()
	project := reconciliationProject(t, writer, "live-checklist-commit")
	const change = "fragmented-checklist"
	input := storage.RuntimePlanImport{ProjectKey: project, Change: change, Credential: reconciliationOwner, RequestID: "original-checklist"}
	for i := 1; i <= 48; i++ {
		title := fmt.Sprintf("Task %02d %s", i, strings.Repeat("detail ", 430))
		input.Entries = append(input.Entries, codec.Entry{Key: fmt.Sprintf("1.%d", i), Title: title, Fingerprint: digestCredential(title)})
	}
	before := mongoPlanControlCursor(t, peer, project)
	stop := rejectPlanControlCommit(t, writer)
	rejected, err := writer.ImportRuntimePlan(ctx, input)
	stop()
	assertClaimFault(t, err, "COMMIT_UNKNOWN")
	if live, readErr := peer.ListRuntimeTasks(ctx, project, reconciliationOwner, change); rejected != nil || readErr != nil || len(live) != 0 {
		t.Fatalf("failed commit published or returned tasks: %d live, %d returned (%v)", len(live), len(rejected), readErr)
	}
	var original, later []storage.RuntimeTask
	monitored, stop := losePlanControlCommitReply(t, writer, func() {
		var err error
		original, err = peer.ImportRuntimePlan(ctx, input)
		if err != nil || len(original) != len(input.Entries) {
			t.Fatalf("peer could not recover the first checklist: %d tasks (%v)", len(original), err)
		}
		next := input
		next.RequestID = "second-checklist"
		next.Entries = append(append([]codec.Entry(nil), input.Entries...), codec.Entry{Key: "1.49", Title: "New task", Fingerprint: digestCredential("New task")})
		later, err = peer.ImportRuntimePlan(ctx, next)
		if err != nil || len(later) != len(original)+1 || later[0].ID != original[0].ID {
			t.Fatalf("later import changed the original task identities: %d tasks (%v)", len(later), err)
		}
	})

	// when
	recovered, err := monitored.ImportRuntimePlan(ctx, input)
	stop()

	// then
	if err != nil || !reflect.DeepEqual(recovered, original) {
		t.Fatalf("lost checklist reply did not restore the original response: %d tasks (%v)", len(recovered), err)
	}
	verifyMongoReceiptWhileLocked(t, writer, peer, project, original, func(ctx context.Context, changed bool) ([]storage.RuntimeTask, error) {
		replay := input
		if changed {
			replay.Goal = "Different checklist goal"
		}
		return peer.ImportRuntimePlan(ctx, replay)
	})
	filter := append(projectTaskFilter(keyForProject(project)), bson.E{Key: "_id.request", Value: input.RequestID},
		bson.E{Key: "_id.kind", Value: bson.Regex{Pattern: "^checklist-import-part:"}})
	parts, err := peer.db.Collection(receiptCollection).CountDocuments(ctx, filter)
	if err != nil || parts < 2 {
		t.Fatalf("expected a fragmented response: %d parts (%v)", parts, err)
	}
	plan, err := peer.readChecklistPlan(ctx, planID{Scope: keyForProject(project), Change: change})
	if err != nil || plan.ImportVersion != 2 {
		t.Fatalf("recovery changed the newer plan: version %d (%v)", plan.ImportVersion, err)
	}
	current, err := peer.ListRuntimeTasks(ctx, project, reconciliationOwner, change)
	if err != nil || len(current) != len(later) {
		t.Fatalf("recovery changed the newer task set: %d tasks (%v)", len(current), err)
	}
	if after := mongoPlanControlCursor(t, peer, project); after != before+2 {
		t.Fatalf("expected two import events, got %d", after-before)
	}
	t.Log("MongoDB recovered every original checklist fragment after a peer appended another task")
}
