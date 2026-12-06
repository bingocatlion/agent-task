//go:build mongodb_integration

// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"reflect"
	"testing"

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
