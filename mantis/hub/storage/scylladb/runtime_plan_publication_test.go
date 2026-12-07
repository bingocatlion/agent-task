// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"reflect"
	"testing"

	"mantis.local/mantis/hub/storage"
)

// A lost commit must reconcile the original task IDs, document revisions and publication history.
func TestScyllaPlanPublicationReplaysOneAtomicImport(t *testing.T) {
	db, writer, key, _ := runtimeFixture(t)
	_, keys := testGraphStorage(t)
	writer.contentKeys = keys
	peer := &TenantStore{db: db, contentKeys: keys}
	ctx := t.Context()
	const change = "publish-plan"
	const checklist = "- [ ] 1.1 Publish the required changes\r\n"
	bundle := storage.PlanBundleInput{Project: key.Project, Change: change, Files: map[string]string{"tasks.md": checklist, "design.md": ""}}
	compile := fixturePlanCompiler(t, key)
	preview, err := writer.PreviewRuntimePlanBundle(ctx, key, testOwnerBearer, bundle, compile)
	if err != nil {
		t.Fatal(err)
	}
	apply := storage.ApplyPlanBundleInput{Project: key.Project, Change: change, ImportID: preview.ImportID,
		ManifestSHA256: preview.ManifestSHA256, ExpectedPlanVersion: &preview.ExpectedPlanVersion}
	db.failBeforeCAS = true
	_, err = writer.ApplyRuntimePlanBundle(ctx, key, testOwnerBearer, apply, compile)
	assertRuntimeFault(t, err, "COMMIT_UNKNOWN")
	board, err := peer.SnapshotRuntimeProject(ctx, key, testOwnerBearer)
	if err != nil || len(board.Tasks) != 0 || board.Cursor != 0 {
		t.Fatalf("failed plan exposed unpublished data: %+v, %v", board, err)
	}
	records, err := peer.ListRuntimePlanImports(ctx, key, testOwnerBearer, change)
	if err != nil || len(records) != 1 || records[0].PublishedVersion != 0 {
		t.Fatalf("failed plan changed its preview history: %+v, %v", records, err)
	}
	db.loseCASReply = true
	first, err := writer.ApplyRuntimePlanBundle(ctx, key, testOwnerBearer, apply, compile)
	if err != nil || first.PlanVersion != 1 || len(first.Tasks) != 1 || len(first.Documents) != 2 {
		t.Fatalf("original call could not prove the committed publication: %+v, %v", first, err)
	}
	if prior, err := peer.ApplyRuntimePlanBundle(ctx, key, testOwnerBearer, apply, compile); err != nil || !reflect.DeepEqual(prior, first) {
		t.Fatalf("peer replay changed the initial publication: %+v, %v", prior, err)
	}
	for _, doc := range first.Documents {
		saved, err := peer.ReadRuntimePlanDocument(ctx, key, testAgentBearer, doc.DocumentRef)
		if err != nil || string(saved.Content) != bundle.Files[doc.Name] {
			t.Fatalf("published document did not preserve original bytes: %+v, %v", saved.DocumentMeta, err)
		}
	}
	bundle.Files["design.md"] = "Revised design\n"
	later, err := peer.PreviewRuntimePlanBundle(ctx, key, testOwnerBearer, bundle, compile)
	if err != nil || later.ExpectedPlanVersion != 1 || len(later.Tasks) != 1 || later.Tasks[0].Action != "retain" {
		t.Fatalf("later preview did not retain the original task: %+v, %v", later, err)
	}
	second, err := peer.ApplyRuntimePlanBundle(ctx, key, testOwnerBearer, storage.ApplyPlanBundleInput{Project: key.Project, Change: change,
		ImportID: later.ImportID, ManifestSHA256: later.ManifestSHA256, ExpectedPlanVersion: &later.ExpectedPlanVersion}, compile)
	if err != nil || second.PlanVersion != 2 || len(second.Documents) != 2 || second.Documents[0].Version != 2 || second.Documents[1].Version != 1 {
		t.Fatalf("document revisions changed outside the updated file: %+v, %v", second, err)
	}
	replayed, err := writer.ApplyRuntimePlanBundle(ctx, key, testOwnerBearer, apply, compile)
	if err != nil || !reflect.DeepEqual(first, replayed) {
		t.Fatalf("original publication changed after a later import: %+v, %v", replayed, err)
	}
	changed := apply
	changed.ExpectedPlanVersion = &later.ExpectedPlanVersion
	_, err = writer.ApplyRuntimePlanBundle(ctx, key, testOwnerBearer, changed, compile)
	if !storage.IsReceiptParameterConflict(err) {
		t.Fatalf("changed publication replay was not classified as a receipt conflict: %v", err)
	}
	board, err = peer.SnapshotRuntimeProject(ctx, key, testOwnerBearer)
	if err != nil || len(board.Tasks) != 1 || board.Tasks[0].ID != first.Tasks[0].ID || board.Cursor != 2 {
		t.Fatalf("retry created another task or event: %+v, %v", board, err)
	}
}

func TestScyllaInlinePreviewRecoversWithoutRecompiling(t *testing.T) {
	db, writer, key, _ := runtimeFixture(t)
	_, keys := testGraphStorage(t)
	writer.contentKeys = keys
	peer := &TenantStore{db: db, contentKeys: keys}
	ctx := t.Context()
	in := storage.PlanBundleInput{Project: key.Project, Change: "inline-preview", Files: map[string]string{
		"tasks.md": "- [ ] 1.1 Verify inline plan.\n",
	}}
	compiler := fixturePlanCompiler(t, key)
	compileCount := 0
	compile := func(in storage.PlanBundleInput) (storage.RuntimePlanImport, []storage.ImportFile, []storage.ImportTaskDiff, error) {
		compileCount++
		return compiler(in)
	}
	db.failBeforeCAS = true
	_, err := writer.PreviewRuntimePlanBundle(ctx, key, testOwnerBearer, in, compile)
	assertRuntimeFault(t, err, "COMMIT_UNKNOWN")
	if history, err := peer.ListRuntimePlanImports(ctx, key, testOwnerBearer, in.Change); err != nil || len(history) != 0 || compileCount != 1 {
		t.Fatalf("unconfirmed preview created a history entry or recompiled: %d compilations, %v", compileCount, err)
	}
	db.loseCASReply = true
	preview, err := writer.PreviewRuntimePlanBundle(ctx, key, testOwnerBearer, in, compile)
	if err != nil || preview.ImportID == "" || preview.ExpectedPlanVersion != 0 || compileCount != 2 {
		t.Fatalf("original call could not prove the committed inline preview: %d compilations, %v", compileCount, err)
	}
	if replay, err := peer.PreviewRuntimePlanBundle(ctx, key, testOwnerBearer, in, compile); err != nil || !reflect.DeepEqual(replay, preview) || compileCount != 2 {
		t.Fatalf("peer replay changed the original inline preview: %d compilations, %v", compileCount, err)
	}
}
