//go:build mongodb_integration

// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"reflect"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/hub/storage"
)

func verifyMongoStageCommitRecovery(t *testing.T, source, reader *Store) {
	t.Helper()
	ctx := t.Context()
	writer, peer := *source, *reader
	writer.contentKeys = graphFixtureKeyring(t)
	peer.contentKeys = writer.contentKeys
	project := reconciliationProject(t, &writer, "staged-commit-proof")
	const change = "original-upload"
	const tasks = "- [ ] 1.1 Verify the committed upload\n"
	const proposal = "Keep the original preview.\n"
	proof := func(text string) storage.PlanStageFileProof {
		return storage.PlanStageFileProof{Size: len(text), SHA256: digestCredential(text)}
	}
	manifest := storage.PlanStageInput{Bundle: storage.PlanBundleInput{Project: project.Project, Change: change},
		FileProofs: map[string]storage.PlanStageFileProof{"tasks.md": proof(tasks), "proposal.md": proof(proposal)}, RequestID: "create-stage"}
	stage, err := writer.StartRuntimePlanStage(ctx, project, reconciliationOwner, manifest)
	if err != nil {
		t.Fatal(err)
	}
	ref := storage.PlanStageRef{Project: project.Project, Change: change, StageID: stage.StageID}
	id, err := checkedPlanStageID(project, ref)
	if err != nil {
		t.Fatal(err)
	}
	fileCount := func(want int64) {
		t.Helper()
		count, err := peer.db.Collection(planBundlePartCollection).CountDocuments(ctx, planPartFilter(id, planPartStageFile))
		if err != nil || count != want {
			t.Fatalf("expected %d pending upload files, got %d (%v)", want, count, err)
		}
	}
	compileCount := 0
	compile := func(in storage.PlanBundleInput) (storage.RuntimePlanImport, []storage.ImportFile, []storage.ImportTaskDiff, error) {
		compileCount++
		out, files, diff, err := planPreviewFixtureCompiler(in)
		out.ProjectKey = project
		return out, files, diff, err
	}
	rejected := bson.D{{Key: "errorCode", Value: 50}, {Key: "errorLabels", Value: bson.A{"UnknownTransactionCommitResult"}}}
	lost := bson.D{{Key: "writeConcernError", Value: bson.D{{Key: "code", Value: 50}, {Key: "errmsg", Value: "fixture lost staged commit result"}}},
		{Key: "errorLabels", Value: bson.A{"UnknownTransactionCommitResult"}}}
	stop := enableReconciliationFault(t, &writer, "commitTransaction", rejected)
	err = writer.PutRuntimePlanStageFile(ctx, project, reconciliationOwner, ref, "tasks.md", []byte(tasks), proof(tasks))
	stop()
	assertClaimFault(t, err, "COMMIT_UNKNOWN")
	fileCount(0)
	stop = enableReconciliationFault(t, &writer, "commitTransaction", lost)
	err = writer.PutRuntimePlanStageFile(ctx, project, reconciliationOwner, ref, "tasks.md", []byte(tasks), proof(tasks))
	stop()
	if err != nil {
		t.Fatalf("committed MongoDB stage file did not recover after reply loss: %v", err)
	}
	fileCount(1)
	if err := peer.PutRuntimePlanStageFile(ctx, project, reconciliationOwner, ref, "proposal.md", []byte(proposal), proof(proposal)); err != nil {
		t.Fatal(err)
	}
	stop = enableReconciliationFault(t, &writer, "commitTransaction", rejected)
	unconfirmed, err := writer.PreviewRuntimePlanStage(ctx, project, reconciliationOwner, ref, compile)
	stop()
	assertClaimFault(t, err, "COMMIT_UNKNOWN")
	if unconfirmed.ImportID != "" || compileCount != 1 {
		t.Fatalf("unconfirmed preview returned state or repeated compilation: id=%q, compilations=%d", unconfirmed.ImportID, compileCount)
	}
	fileCount(2)
	stop = enableReconciliationFault(t, &writer, "commitTransaction", lost)
	preview, err := writer.PreviewRuntimePlanStage(ctx, project, reconciliationOwner, ref, compile)
	stop()
	if err != nil || preview.ImportID == "" || len(preview.Files) != 2 || compileCount != 2 {
		t.Fatalf("original MongoDB preview was not recovered: id=%q compilations=%d (%v)", preview.ImportID, compileCount, err)
	}
	t.Run("replays both the upload proof and preview while locked", func(t *testing.T) {
		defer lockMongoProjectMutation(t, &writer, project)()
		t.Run("accepted upload", func(t *testing.T) {
			limited, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			if err := peer.PutRuntimePlanStageFile(limited, project, reconciliationOwner, ref, "tasks.md", []byte(tasks), proof(tasks)); err != nil {
				t.Fatalf("project lock prevented replay of an accepted stage file: %v", err)
			}
			assertClaimFault(t, peer.PutRuntimePlanStageFile(limited, project, reconciliationOwner, ref, "tasks.md", []byte("different"), proof(tasks)), "CONFLICT")
		})
		t.Run("completed preview", func(t *testing.T) {
			limited, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			replayed, err := peer.PreviewRuntimePlanStage(limited, project, reconciliationOwner, ref, compile)
			if err != nil || !reflect.DeepEqual(replayed, preview) || compileCount != 2 {
				t.Fatalf("project lock prevented replay of the staged preview: %v", err)
			}
		})
	})
	fileCount(0)
	actual, err := peer.PreviewRuntimePlanStage(ctx, project, reconciliationOwner, ref, compile)
	if err != nil || !reflect.DeepEqual(actual, preview) || compileCount != 2 {
		t.Fatalf("peer returned a different preview: %v", err)
	}
	if err := peer.PutRuntimePlanStageFile(ctx, project, reconciliationOwner, ref, "tasks.md", []byte(tasks), proof(tasks)); err != nil {
		t.Fatal(err)
	}
	fileCount(0)
	assertClaimFault(t, peer.PutRuntimePlanStageFile(ctx, project, reconciliationOwner, ref, "tasks.md", []byte("different"), proof(tasks)), "CONFLICT")
	t.Log("MongoDB recovered the immutable upload and original staged preview after majority commit reply loss")
}

func verifyMongoInlinePreviewRecovery(t *testing.T, source, reader *Store) {
	t.Helper()
	ctx := t.Context()
	writer, peer := *source, *reader
	writer.contentKeys = graphFixtureKeyring(t)
	peer.contentKeys = writer.contentKeys
	project := reconciliationProject(t, &writer, "inline-preview-proof")
	input := storage.PlanBundleInput{Project: project.Project, Change: "original-inline", RequestID: "original-request",
		Files: map[string]string{"tasks.md": "- [ ] 1.1 Verify the original receipt\n", "proposal.md": "Keep the original preview.\n"}}
	compilations := 0
	compile := func(in storage.PlanBundleInput) (storage.RuntimePlanImport, []storage.ImportFile, []storage.ImportTaskDiff, error) {
		compilations++
		if in.RequestID != "" {
			t.Fatal("request ID reached the plan compiler")
		}
		out, files, diff, err := planPreviewFixtureCompiler(in)
		out.ProjectKey = project
		return out, files, diff, err
	}
	rejected := bson.D{{Key: "errorCode", Value: 50}, {Key: "errorLabels", Value: bson.A{"UnknownTransactionCommitResult"}}}
	lost := bson.D{{Key: "writeConcernError", Value: bson.D{{Key: "code", Value: 50}, {Key: "errmsg", Value: "fixture lost inline commit result"}}},
		{Key: "errorLabels", Value: bson.A{"UnknownTransactionCommitResult"}}}
	stop := enableReconciliationFault(t, &writer, "commitTransaction", rejected)
	missing, err := writer.PreviewRuntimePlanBundle(ctx, project, reconciliationOwner, input, compile)
	stop()
	assertClaimFault(t, err, "COMMIT_UNKNOWN")
	if missing.ImportID != "" || compilations != 1 {
		t.Fatalf("failed commit exposed state or recompiled: %+v (%d)", missing, compilations)
	}
	stop = enableReconciliationFault(t, &writer, "commitTransaction", lost)
	original, err := writer.PreviewRuntimePlanBundle(ctx, project, reconciliationOwner, input, compile)
	stop()
	if err != nil || original.ImportID == "" || original.ExpectedPlanVersion != 0 || compilations != 2 {
		t.Fatalf("ambiguous majority commit did not return the original preview: %+v (%d compilations, %v)", original, compilations, err)
	}
	publish := func(preview storage.PlanImportPreview, version int64) {
		t.Helper()
		out, err := peer.ApplyRuntimePlanBundle(ctx, project, reconciliationOwner, storage.ApplyPlanBundleInput{
			Project: project.Project, Change: input.Change, ImportID: preview.ImportID,
			ManifestSHA256: preview.ManifestSHA256, ExpectedPlanVersion: &preview.ExpectedPlanVersion,
		}, compile)
		if err != nil || out.PlanVersion != version {
			t.Fatalf("expected peer plan %d: %+v (%v)", version, out, err)
		}
	}
	publish(original, 1)
	later := input
	later.RequestID, later.Goal = "", "Second version"
	next, err := peer.PreviewRuntimePlanBundle(ctx, project, reconciliationOwner, later, compile)
	if err != nil {
		t.Fatal(err)
	}
	publish(next, 2)
	compiled := compilations
	verifyMongoReceiptWhileLocked(t, &writer, &peer, project, original, func(ctx context.Context, changed bool) (storage.PlanImportPreview, error) {
		replay := input
		if changed {
			replay.Goal = "Different goal under write lock"
		}
		return peer.PreviewRuntimePlanBundle(ctx, project, reconciliationOwner, replay, compile)
	})
	replay, err := peer.PreviewRuntimePlanBundle(ctx, project, reconciliationOwner, input, compile)
	if err != nil || !reflect.DeepEqual(replay, original) || compilations != compiled {
		t.Fatalf("replay changed the original preview or compiled again: %+v (%v)", replay, err)
	}
	input.Goal = "Invalid reuse"
	_, err = peer.PreviewRuntimePlanBundle(ctx, project, reconciliationOwner, input, compile)
	assertClaimFault(t, err, "CONFLICT")
	t.Log("MongoDB recovered and replayed the original keyed inline preview across two plan versions")
}

// verifyMongoFrozenPlanReplay uses a dedicated tenant so the freeze can remain in place.
func verifyMongoFrozenPlanReplay(t *testing.T, source, reader *Store) {
	t.Helper()
	ctx := t.Context()
	writer, peer := *source, *reader
	writer.contentKeys = graphFixtureKeyring(t)
	peer.contentKeys = writer.contentKeys
	project := storage.ProjectKey{Tenant: "frozen-plan-receipts", Project: "plans"}
	if err := writer.BootstrapRuntimeOwner(ctx, project.Tenant, reconciliationOwner); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.CreateRuntimeProject(ctx, project, reconciliationOwner, "done"); err != nil {
		t.Fatal(err)
	}
	const tasks = "- [ ] 1.1 Reconcile the original OpenSpec write\n"
	const proposal = "The second upload is pending.\n"
	proof := func(text string) storage.PlanStageFileProof {
		return storage.PlanStageFileProof{Size: len(text), SHA256: digestCredential(text)}
	}
	manifest := storage.PlanStageInput{Bundle: storage.PlanBundleInput{Project: project.Project, Change: "staged"},
		FileProofs: map[string]storage.PlanStageFileProof{"tasks.md": proof(tasks), "proposal.md": proof(proposal)}, RequestID: "start-frozen-stage"}
	stage, err := writer.StartRuntimePlanStage(ctx, project, reconciliationOwner, manifest)
	if err != nil {
		t.Fatal(err)
	}
	ref := storage.PlanStageRef{Project: project.Project, Change: manifest.Bundle.Change, StageID: stage.StageID}
	if err := writer.PutRuntimePlanStageFile(ctx, project, reconciliationOwner, ref, "tasks.md", []byte(tasks), proof(tasks)); err != nil {
		t.Fatal(err)
	}
	compilations := 0
	compile := func(in storage.PlanBundleInput) (storage.RuntimePlanImport, []storage.ImportFile, []storage.ImportTaskDiff, error) {
		compilations++
		plan, files, diff, err := planPreviewFixtureCompiler(in)
		plan.ProjectKey = project
		return plan, files, diff, err
	}
	input := storage.PlanBundleInput{Project: project.Project, Change: "published", RequestID: "preview-frozen-plan",
		Files: map[string]string{"tasks.md": tasks, "proposal.md": proposal}}
	preview, err := writer.PreviewRuntimePlanBundle(ctx, project, reconciliationOwner, input, compile)
	if err != nil {
		t.Fatal(err)
	}
	publication := storage.ApplyPlanBundleInput{Project: project.Project, Change: input.Change, ImportID: preview.ImportID,
		ManifestSHA256: preview.ManifestSHA256, ExpectedPlanVersion: &preview.ExpectedPlanVersion}
	published, err := writer.ApplyRuntimePlanBundle(ctx, project, reconciliationOwner, publication, compile)
	if err != nil || published.PlanVersion != 1 {
		t.Fatalf("could not publish the frozen replay fixture: %+v %v", published, err)
	}
	worker := createReconciliationAgent(t, &writer, project, "frozen-plan-worker")
	if _, err := writer.BeginTenantWriteFreeze(ctx, project.Tenant, reconciliationOwner, "freeze-plan-receipts", 1); err != nil {
		t.Fatal(err)
	}
	id := keyForProject(project)
	projectRows := peer.db.Collection(projectCollection)
	projectFilter := bson.D{{Key: "_id", Value: id}}
	before, err := projectRows.FindOne(ctx, projectFilter).Raw()
	if err != nil {
		t.Fatal(err)
	}

	restarted, err := peer.StartRuntimePlanStage(ctx, project, reconciliationOwner, manifest)
	if err != nil || restarted != stage {
		t.Fatalf("frozen stage receipt failed to replay: %+v %v", restarted, err)
	}
	if err := peer.PutRuntimePlanStageFile(ctx, project, reconciliationOwner, ref, "tasks.md", []byte(tasks), proof(tasks)); err != nil {
		t.Fatalf("frozen committed upload failed to replay: %v", err)
	}
	replayedPreview, err := peer.PreviewRuntimePlanBundle(ctx, project, reconciliationOwner, input, compile)
	if err != nil || !reflect.DeepEqual(replayedPreview, preview) {
		t.Fatalf("frozen preview did not return its original view: %v", err)
	}
	replayedPublication, err := peer.ApplyRuntimePlanBundle(ctx, project, reconciliationOwner, publication, compile)
	if err != nil || !reflect.DeepEqual(replayedPublication, published) || compilations != 2 {
		t.Fatalf("frozen publication did not return its original result: %v", err)
	}

	assertClaimFault(t, peer.PutRuntimePlanStageFile(ctx, project, worker, ref, "tasks.md", []byte(tasks), proof(tasks)), "FORBIDDEN")
	assertClaimFault(t, peer.PutRuntimePlanStageFile(ctx, project, reconciliationOwner, ref, "tasks.md", []byte(proposal), proof(proposal)), "CONFLICT")
	assertClaimFault(t, peer.PutRuntimePlanStageFile(ctx, project, reconciliationOwner, ref, "proposal.md", []byte(proposal), proof(proposal)), "STORAGE_FROZEN")
	manifest.RequestID = "another-stage"
	_, err = peer.StartRuntimePlanStage(ctx, project, reconciliationOwner, manifest)
	assertClaimFault(t, err, "STORAGE_FROZEN")
	publication.ManifestSHA256 = digestCredential("different preview")
	_, err = peer.ApplyRuntimePlanBundle(ctx, project, reconciliationOwner, publication, compile)
	assertClaimFault(t, err, "CONFLICT")
	after, err := projectRows.FindOne(ctx, projectFilter).Raw()
	if err != nil || !reflect.DeepEqual(before, after) || compilations != 2 {
		t.Fatalf("frozen replay wrote project state or reran the compiler: %v", err)
	}
}
