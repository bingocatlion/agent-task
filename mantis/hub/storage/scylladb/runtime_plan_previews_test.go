// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"reflect"
	"slices"
	"strings"
	"testing"

	"mantis.local/mantis/hub/storage"
)

// A complete stage previews once and does not publish tasks, even after the plan advances.
func TestScyllaPlanPreviewKeepsPublishedStateAndOriginalStage(t *testing.T) {
	db, writer, key, _ := runtimeFixture(t)
	_, keys := testGraphStorage(t)
	writer.contentKeys = keys
	peer := &TenantStore{db: db, contentKeys: keys}
	ctx := t.Context()
	const change = "preview-plan"
	files := map[string]string{"tasks.md": "- [ ] 1.1 Import fixture\r\n", "design.md": strings.Repeat("Synthetic preview source\n", 17000)}
	in := storage.PlanStageInput{Bundle: storage.PlanBundleInput{Project: key.Project, Change: change}, FileProofs: make(map[string]storage.PlanStageFileProof)}
	for path, content := range files {
		in.FileProofs[path] = storage.PlanStageFileProof{Size: len(content), SHA256: contentRef([]byte(content))}
	}
	compile := fixturePlanCompiler(t, key)
	stage, err := writer.StartRuntimePlanStage(ctx, key, testOwnerBearer, in)
	if err != nil {
		t.Fatal(err)
	}
	ref := storage.PlanStageRef{Project: key.Project, Change: change, StageID: stage.StageID}
	_, err = peer.PreviewRuntimePlanStage(ctx, key, testOwnerBearer, ref, compile)
	assertRuntimeFault(t, err, "CONFLICT")
	for path, content := range files {
		if err := writer.PutRuntimePlanStageFile(ctx, key, testOwnerBearer, ref, path, []byte(content), in.FileProofs[path]); err != nil {
			t.Fatal(err)
		}
	}
	before, err := writer.SnapshotRuntimeProject(ctx, key, testOwnerBearer)
	if err != nil {
		t.Fatal(err)
	}
	preview, err := peer.PreviewRuntimePlanStage(ctx, key, testOwnerBearer, ref, compile)
	if err != nil || preview.ExpectedPlanVersion != 0 || len(preview.Tasks) != 1 || preview.Tasks[0].Action != "add" || len(preview.Files) != 2 {
		t.Fatalf("unexpected stage preview: %+v, %v", preview, err)
	}
	after, err := writer.SnapshotRuntimeProject(ctx, key, testOwnerBearer)
	if err != nil || !reflect.DeepEqual(before, after) {
		t.Fatalf("preview changed published project state: %+v, %v", after, err)
	}
	input := checklistImport(t, key, change, files["tasks.md"], false)
	if _, err := writer.ImportRuntimePlan(ctx, input); err != nil {
		t.Fatal(err)
	}
	replay, err := writer.PreviewRuntimePlanStage(ctx, key, testOwnerBearer, ref, compile)
	if err != nil || !reflect.DeepEqual(preview, replay) {
		t.Fatalf("original preview changed after a later import: %+v, %v", replay, err)
	}
}

func fixturePlanCompiler(t *testing.T, key storage.ProjectKey) storage.CompilePlanBundle {
	t.Helper()
	return func(in storage.PlanBundleInput) (storage.RuntimePlanImport, []storage.ImportFile, []storage.ImportTaskDiff, error) {
		outline := checklistImport(t, key, in.Change, in.Files["tasks.md"], false)
		outline.RepositoryID, outline.Goal = in.RepositoryID, in.Goal
		var files []storage.ImportFile
		for path, text := range in.Files {
			files = append(files, storage.ImportFile{Path: path, Document: storage.PlanBundleDocumentName(path), SHA256: contentRef([]byte(text))})
		}
		slices.SortFunc(files, func(a, b storage.ImportFile) int { return strings.Compare(a.Path, b.Path) })
		var diff []storage.ImportTaskDiff
		for i, entry := range outline.Entries {
			diff = append(diff, storage.ImportTaskDiff{Key: entry.Key, Line: i + 1, Action: "add", Title: entry.Title})
		}
		return outline, files, diff, nil
	}
}
