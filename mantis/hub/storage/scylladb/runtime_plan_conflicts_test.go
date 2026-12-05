// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"testing"

	"mantis.local/mantis/hub/storage"
)

// Retrying an older review cannot close a newly observed conflict with the same ID.
func TestScyllaPlanConflictReviewPreservesRecurringConflict(t *testing.T) {
	db, writer, key, _ := runtimeFixture(t)
	_, keys := testGraphStorage(t)
	writer.contentKeys = keys
	peer := &TenantStore{db: db, contentKeys: keys}
	ctx := t.Context()
	const change = "conflict-fixture"
	conflict := storage.PlanImportConflict{ID: "conflict-record", Phase: "apply", SourceID: "original-preview", Code: "CONFLICT", Message: "The inspected plan changed."}
	if err := writer.RecordRuntimePlanConflict(ctx, key, testOwnerBearer, change, conflict); err != nil {
		t.Fatal(err)
	}
	in := storage.ReviewPlanImportConflictInput{PlanImportHistoryInput: storage.PlanImportHistoryInput{Project: key.Project, Change: change},
		ID: conflict.ID, RequestID: "review-original"}
	db.failBeforeCAS = true
	err := peer.ReviewRuntimePlanConflict(ctx, key, testOwnerBearer, in)
	assertRuntimeFault(t, err, "COMMIT_UNKNOWN")
	pending, err := writer.ListRuntimePlanConflicts(ctx, key, testOwnerBearer, change)
	if err != nil || len(pending) != 1 || pending[0].Message != conflict.Message {
		t.Fatalf("uncommitted review hid a pending conflict: %+v, %v", pending, err)
	}
	db.loseCASReply = true
	if err := writer.ReviewRuntimePlanConflict(ctx, key, testOwnerBearer, in); err != nil {
		t.Fatalf("original call could not prove the committed review: %v", err)
	}
	pending, err = peer.ListRuntimePlanConflicts(ctx, key, testOwnerBearer, change)
	if err != nil || len(pending) != 0 {
		t.Fatalf("committed review did not close the item: %+v, %v", pending, err)
	}
	if err := peer.RecordRuntimePlanConflict(ctx, key, testOwnerBearer, change, conflict); err != nil {
		t.Fatal(err)
	}
	if err := peer.ReviewRuntimePlanConflict(ctx, key, testOwnerBearer, in); err != nil {
		t.Fatal(err)
	}
	pending, err = writer.ListRuntimePlanConflicts(ctx, key, testOwnerBearer, change)
	if err != nil || len(pending) != 1 || pending[0].ID != conflict.ID {
		t.Fatalf("original confirmation closed a recurring conflict: %+v, %v", pending, err)
	}
	events, err := peer.ReadRuntimeProjectEvents(ctx, key, testOwnerBearer, 0, true)
	if err != nil || len(events.Items) != 1 || events.Items[0].Kind != storage.PlanConflictReviewEvent {
		t.Fatalf("expected one committed review event: %+v, %v", events.Items, err)
	}
}

func TestScyllaPlanConflictObservationRecoversOnlyItsOwnCommit(t *testing.T) {
	db, writer, key, _ := runtimeFixture(t)
	_, keys := testGraphStorage(t)
	writer.contentKeys = keys
	peer := &TenantStore{db: db, contentKeys: keys}
	ctx := t.Context()
	const change = "conflict-observation"
	conflict := storage.PlanImportConflict{ID: "observed-conflict", Phase: "apply", SourceID: "source-preview",
		Code: "VERSION_CONFLICT", Message: "The inspected plan changed."}
	record := func(store *TenantStore) error {
		return store.RecordRuntimePlanConflict(ctx, key, testOwnerBearer, change, conflict)
	}
	db.failBeforeCAS = true
	assertRuntimeFault(t, record(writer), "COMMIT_UNKNOWN")
	pending, err := peer.ListRuntimePlanConflicts(ctx, key, testOwnerBearer, change)
	if err != nil || len(pending) != 0 {
		t.Fatalf("unconfirmed observation created a pending conflict: %+v (%v)", pending, err)
	}

	db.loseCASReply = true
	if err := record(writer); err != nil {
		t.Fatalf("original call could not prove the committed conflict observation: %v", err)
	}
	pending, err = peer.ListRuntimePlanConflicts(ctx, key, testOwnerBearer, change)
	if err != nil || len(pending) != 1 || pending[0].ID != conflict.ID || pending[0].Message != conflict.Message {
		t.Fatalf("peer did not find one committed observation: %+v (%v)", pending, err)
	}
	original := pending[0]
	db.failBeforeCAS = true
	assertRuntimeFault(t, record(writer), "COMMIT_UNKNOWN")
	pending, err = peer.ListRuntimePlanConflicts(ctx, key, testOwnerBearer, change)
	if err != nil || len(pending) != 1 || pending[0] != original {
		t.Fatalf("later unconfirmed observation disturbed the original: %+v (%v)", pending, err)
	}
}
