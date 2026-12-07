//go:build mongodb_integration

// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"os"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readconcern"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
	"mantis.local/mantis/hub/storage"
)

func verifyMongoStageStartRecovery(t *testing.T, source, reader *Store) {
	// given
	t.Helper()
	ctx := t.Context()
	writer, peer := *source, *reader
	writer.contentKeys = graphFixtureKeyring(t)
	peer.contentKeys = writer.contentKeys
	project := reconciliationProject(t, &writer, "stage-start-commit-proof")
	const change = "start-stage"
	const checklist = "- [ ] 1.1 Retain the original stage\n"
	proof := storage.PlanStageFileProof{SHA256: digestCredential(checklist), Size: len(checklist)}
	input := storage.PlanStageInput{Bundle: storage.PlanBundleInput{Project: project.Project, Change: change},
		RequestID: "original-stage", FileProofs: map[string]storage.PlanStageFileProof{"tasks.md": proof}}
	countStages := func(want int64) {
		t.Helper()
		filter := append(projectTaskFilter(keyForProject(project)), bson.E{Key: "_id.change", Value: change})
		count, err := peer.db.Collection(planStageCollection).CountDocuments(ctx, filter)
		if err != nil || count != want {
			t.Fatalf("expected %d stages: %d (%v)", want, count, err)
		}
	}
	before := mongoPlanControlCursor(t, &peer, project)
	stop := rejectPlanControlCommit(t, &writer)
	_, err := writer.StartRuntimePlanStage(ctx, project, reconciliationOwner, input)
	stop()
	assertClaimFault(t, err, "COMMIT_UNKNOWN")
	countStages(0)
	var original storage.PlanStage
	monitored, stop := losePlanControlCommitReply(t, &writer, func() {
		var err error
		original, err = peer.StartRuntimePlanStage(ctx, project, reconciliationOwner, input)
		if err != nil || original.StageID == "" {
			t.Fatalf("peer did not find the committed stage: %+v (%v)", original, err)
		}
		bundle := storage.PlanBundleInput{Project: project.Project, Change: change, Files: map[string]string{
			"tasks.md": checklist, "proposal.md": "Advance the plan.\n",
		}}
		compile := func(in storage.PlanBundleInput) (storage.RuntimePlanImport, []storage.ImportFile, []storage.ImportTaskDiff, error) {
			out, files, diff, err := planPreviewFixtureCompiler(in)
			out.ProjectKey = project
			return out, files, diff, err
		}
		preview, err := peer.PreviewRuntimePlanBundle(ctx, project, reconciliationOwner, bundle, compile)
		if err != nil {
			t.Fatal(err)
		}
		applied, err := peer.ApplyRuntimePlanBundle(ctx, project, reconciliationOwner, storage.ApplyPlanBundleInput{Project: project.Project, Change: change,
			ImportID: preview.ImportID, ManifestSHA256: preview.ManifestSHA256, ExpectedPlanVersion: &preview.ExpectedPlanVersion}, compile)
		if err != nil || applied.PlanVersion != 1 {
			t.Fatalf("peer did not advance the plan: %+v (%v)", applied, err)
		}
	})

	// when
	got, err := monitored.StartRuntimePlanStage(ctx, project, reconciliationOwner, input)
	stop()

	// then
	if err != nil || got.StageID == "" || got != original {
		t.Fatalf("lost stage reply did not restore the original stage: %+v (%v)", got, err)
	}
	verifyMongoReceiptWhileLocked(t, &writer, &peer, project, original, func(ctx context.Context, changed bool) (storage.PlanStage, error) {
		replay := input
		if changed {
			replay.FileProofs = map[string]storage.PlanStageFileProof{
				"tasks.md": {SHA256: digestCredential("Different checklist."), Size: len("Different checklist.")},
			}
		}
		return peer.StartRuntimePlanStage(ctx, project, reconciliationOwner, replay)
	})
	countStages(1)
	if after := mongoPlanControlCursor(t, &peer, project); after != before+2 {
		t.Fatalf("expected one stage and one publication event, got %d events", after-before)
	}
	t.Log("MongoDB recovered the original stage after a peer advanced the plan")
}

func verifyMongoConflictReviewRecovery(t *testing.T, source, reader *Store) {
	// given
	t.Helper()
	ctx := t.Context()
	writer, peer := *source, *reader
	writer.contentKeys = graphFixtureKeyring(t)
	peer.contentKeys = writer.contentKeys
	project := reconciliationProject(t, &writer, "conflict-review-commit-proof")
	const change = "review-conflict"
	conflict := storage.PlanImportConflict{ID: "original-conflict", Phase: "apply", SourceID: "preview", Code: "VERSION_CONFLICT", Message: "Inspect the current plan."}
	observe := func() {
		t.Helper()
		if err := peer.RecordRuntimePlanConflict(ctx, project, reconciliationOwner, change, conflict); err != nil {
			t.Fatal(err)
		}
	}
	pending := func(want int) {
		t.Helper()
		rows, err := peer.ListRuntimePlanConflicts(ctx, project, reconciliationOwner, change)
		if err != nil || len(rows) != want || (want == 1 && rows[0].ID != conflict.ID) {
			t.Fatalf("expected %d pending conflicts: %+v (%v)", want, rows, err)
		}
	}
	observe()
	input := storage.ReviewPlanImportConflictInput{PlanImportHistoryInput: storage.PlanImportHistoryInput{Project: project.Project, Change: change},
		ID: conflict.ID, RequestID: "review-once"}
	before := mongoPlanControlCursor(t, &peer, project)
	stop := rejectPlanControlCommit(t, &writer)
	err := writer.ReviewRuntimePlanConflict(ctx, project, reconciliationOwner, input)
	stop()
	assertClaimFault(t, err, "COMMIT_UNKNOWN")
	pending(1)
	monitored, stop := losePlanControlCommitReply(t, &writer, func() {
		pending(0)
		observe()
		pending(1)
	})

	// when
	err = monitored.ReviewRuntimePlanConflict(ctx, project, reconciliationOwner, input)
	stop()

	// then
	if err != nil {
		t.Fatalf("lost review reply did not restore the original acknowledgement: %v", err)
	}
	verifyMongoReceiptWhileLocked(t, &writer, &peer, project, struct{}{}, func(ctx context.Context, changed bool) (struct{}, error) {
		replay := input
		if changed {
			replay.ID = "different-conflict"
		}
		return struct{}{}, peer.ReviewRuntimePlanConflict(ctx, project, reconciliationOwner, replay)
	})
	pending(1)
	if after := mongoPlanControlCursor(t, &peer, project); after != before+1 {
		t.Fatalf("expected one review event, got %d events", after-before)
	}
	t.Log("MongoDB acknowledged the original review and kept the recurring conflict pending")
}

func verifyMongoConflictObservationRecovery(t *testing.T, source, reader *Store) {
	t.Helper()
	ctx := t.Context()
	writer, peer := *source, *reader
	writer.contentKeys = graphFixtureKeyring(t)
	peer.contentKeys = writer.contentKeys
	project := reconciliationProject(t, &writer, "conflict-observation-proof")
	const change = "observe-conflict"
	item := storage.PlanImportConflict{ID: "original-conflict", Phase: "apply", SourceID: "preview", Code: "VERSION_CONFLICT", Message: "Inspect the current plan."}
	review := storage.ReviewPlanImportConflictInput{PlanImportHistoryInput: storage.PlanImportHistoryInput{Project: project.Project, Change: change},
		ID: item.ID, RequestID: "review-original"}
	before := mongoPlanControlCursor(t, &peer, project)
	monitored, stop := losePlanControlCommitReply(t, &writer, func() {
		if err := peer.ReviewRuntimePlanConflict(ctx, project, reconciliationOwner, review); err != nil {
			t.Fatal(err)
		}
	})
	err := monitored.RecordRuntimePlanConflict(ctx, project, reconciliationOwner, change, item)
	stop()
	if err != nil {
		t.Fatalf("could not confirm the committed conflict after peer review: %v", err)
	}
	pending, err := peer.ListRuntimePlanConflicts(ctx, project, reconciliationOwner, change)
	if err != nil || len(pending) != 0 || mongoPlanControlCursor(t, &peer, project) != before+1 {
		t.Fatalf("recovery reopened the conflict or duplicated the review: pending=%d (%v)", len(pending), err)
	}
	stop = rejectPlanControlCommit(t, &writer)
	err = writer.RecordRuntimePlanConflict(ctx, project, reconciliationOwner, change, item)
	stop()
	assertClaimFault(t, err, "COMMIT_UNKNOWN")
	pending, err = peer.ListRuntimePlanConflicts(ctx, project, reconciliationOwner, change)
	if err != nil || len(pending) != 0 {
		t.Fatalf("an unconfirmed observation reopened the reviewed item: pending=%d (%v)", len(pending), err)
	}
	monitored, stop = losePlanControlCommitReply(t, &writer, func() {
		if err := peer.RecordRuntimePlanConflict(ctx, project, reconciliationOwner, change, item); err != nil {
			t.Fatal(err)
		}
	})
	err = monitored.RecordRuntimePlanConflict(ctx, project, reconciliationOwner, change, item)
	stop()
	assertClaimFault(t, err, "COMMIT_UNKNOWN")
	if err := peer.ReviewRuntimePlanConflict(ctx, project, reconciliationOwner, review); err != nil {
		t.Fatal(err)
	}
	changed := item
	changed.SourceID = "other-preview"
	assertClaimFault(t, peer.RecordRuntimePlanConflict(ctx, project, reconciliationOwner, change, changed), "CONFLICT")
	pending, err = peer.ListRuntimePlanConflicts(ctx, project, reconciliationOwner, change)
	if err != nil || len(pending) != 1 || pending[0].ID != item.ID || pending[0].SourceID != item.SourceID ||
		pending[0].Message != item.Message || mongoPlanControlCursor(t, &peer, project) != before+1 {
		t.Fatalf("recovery or old review affected the newer observation: pending=%d (%v)", len(pending), err)
	}
	t.Log("MongoDB confirmed the original conflict after review and distinguished a rejected commit and a newer observation")
}

func mongoPlanControlCursor(t *testing.T, store *Store, key storage.ProjectKey) int64 {
	t.Helper()
	project, err := store.readProject(t.Context(), keyForProject(key))
	if err != nil {
		t.Fatal(err)
	}
	return project.EventCursor
}

func rejectPlanControlCommit(t *testing.T, store *Store) func() {
	t.Helper()
	return enableReconciliationFault(t, store, "commitTransaction", bson.D{
		{Key: "errorCode", Value: 50}, {Key: "errorLabels", Value: bson.A{"UnknownTransactionCommitResult"}},
	})
}

func losePlanControlCommitReply(t *testing.T, store *Store, afterCommit func()) (*Store, func()) {
	t.Helper()
	return loseCommitReplyAfter(t, store, 0, afterCommit)
}

func loseCommitReplyAfter(t *testing.T, store *Store, skip int, afterCommit func()) (*Store, func()) {
	t.Helper()
	return monitorCommitReplyLoss(t, store, skip, nil, afterCommit)
}

func monitorCommitReplyLoss(t *testing.T, store *Store, skip int, onStart func(context.Context, *event.CommandStartedEvent), afterCommit func()) (*Store, func()) {
	t.Helper()
	config, err := mongoClientOptions(os.Getenv("MANTIS_MONGODB_TEST_URI"))
	if err != nil {
		t.Fatal(err)
	}
	var stop func()
	arm := func() {
		stop = enableReconciliationFault(t, store, "commitTransaction", bson.D{
			{Key: "writeConcernError", Value: bson.D{{Key: "code", Value: 50}, {Key: "errmsg", Value: "fixture lost the commit result"}}},
			{Key: "errorLabels", Value: bson.A{"UnknownTransactionCommitResult"}},
		})
	}
	if skip == 0 {
		arm()
	}
	config.SetMonitor(&event.CommandMonitor{Started: onStart, Succeeded: func(_ context.Context, command *event.CommandSucceededEvent) {
		if command.CommandName != "commitTransaction" {
			return
		}
		if command.Reply.Lookup("writeConcernError").Type != 0 {
			afterCommit()
		} else if skip > 0 {
			skip--
			if skip == 0 {
				arm()
			}
		}
	}})
	client, err := mongo.Connect(config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { disconnectMongo(t.Context(), client) })
	monitored := *store
	monitored.db = client.Database(store.db.Name(), options.Database().SetReadConcern(readconcern.Majority()).SetWriteConcern(writeconcern.Majority()))
	return &monitored, func() {
		t.Helper()
		if stop == nil {
			t.Fatal("the monitored transaction never reached the selected commit")
		}
		stop()
	}
}
