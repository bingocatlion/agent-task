// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"testing"

	"mantis.local/mantis/hub/storage"
)

// Cross-engine staging must preserve all published and unpublished OpenSpec data and receipts.
func TestScyllaArchiveProjectsOpenSpecWorkspace(t *testing.T) {
	_, source, key, _ := runtimeFixture(t)
	_, keys := testGraphStorage(t)
	source.contentKeys = keys
	ctx := t.Context()
	const change = "archive-plans"
	const text = "- [ ] 1.1 Keep the original task and its publication\n"
	bundle := storage.PlanBundleInput{Project: key.Project, Change: change, Files: map[string]string{"tasks.md": text}}
	compile := fixturePlanCompiler(t, key)
	for i := 0; i < 2; i++ {
		bundle.Goal += "Version. "
		preview, err := source.PreviewRuntimePlanBundle(ctx, key, testOwnerBearer, bundle, compile)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := source.ApplyRuntimePlanBundle(ctx, key, testOwnerBearer, storage.ApplyPlanBundleInput{Project: key.Project,
			Change: change, ImportID: preview.ImportID, ManifestSHA256: preview.ManifestSHA256, ExpectedPlanVersion: &preview.ExpectedPlanVersion}, compile); err != nil {
			t.Fatal(err)
		}
	}
	proof := storage.PlanStageFileProof{Size: len(text), SHA256: contentRef([]byte(text))}
	manifest := storage.PlanStageInput{Bundle: storage.PlanBundleInput{Project: key.Project, Change: change}, RequestID: "stage-before-move",
		FileProofs: map[string]storage.PlanStageFileProof{"tasks.md": proof}}
	stage, err := source.StartRuntimePlanStage(ctx, key, testOwnerBearer, manifest)
	if err != nil {
		t.Fatal(err)
	}
	ref := storage.PlanStageRef{Project: key.Project, Change: change, StageID: stage.StageID}
	if err := source.PutRuntimePlanStageFile(ctx, key, testOwnerBearer, ref, "tasks.md", []byte(text), proof); err != nil {
		t.Fatal(err)
	}
	conflict := storage.PlanImportConflict{ID: "inspect-plan", Phase: "apply", Code: "CONFLICT", Message: "Review this plan."}
	if err := source.RecordRuntimePlanConflict(ctx, key, testOwnerBearer, change, conflict); err != nil {
		t.Fatal(err)
	}
	in := storage.ReviewPlanImportConflictInput{PlanImportHistoryInput: storage.PlanImportHistoryInput{Project: key.Project, Change: change},
		ID: conflict.ID, RequestID: "review-before-move"}
	if err := source.ReviewRuntimePlanConflict(ctx, key, testOwnerBearer, in); err != nil {
		t.Fatal(err)
	}
	archive := runtimeExecutionTestArchive(t, source, key)
	image, err := ProjectRuntimeArchiveWithContentKeys(ctx, archive, keys)
	if err != nil || len(image.Unmapped) != 0 || len(image.PlanControlReceipts) != 2 || image.PlanConflicts.Rows != 1 ||
		image.PlanDrafts.Counts["plan_previews"] != 2 || image.PlanDrafts.Counts["plan_stages"] != 1 || image.PlanDrafts.Counts["plan_stage_files"] != 1 {
		t.Fatalf("archive omitted plan records: unmapped=%v drafts=%v conflicts=%d receipts=%d %v",
			image.Unmapped, image.PlanDrafts.Counts, image.PlanConflicts.Rows, len(image.PlanControlReceipts), err)
	}
	if len(image.Projects[0].Plans) != 1 || image.Projects[0].Plans[0].ImportVersion != 2 {
		t.Fatalf("archived plan version changed: %+v", image.Projects[0].Plans)
	}
	for _, table := range image.PlanDrafts.Tables {
		rows, err := table.Open(ctx)
		if err != nil {
			t.Fatal(err)
		}
		var count int64
		for rows.Next() {
			row, err := rows.Values()
			if err != nil || len(row) != len(table.Columns) {
				t.Fatalf("cannot read %s row: %v", table.Name, err)
			}
			count++
		}
		if err := rows.Close(); err != nil || rows.Err() != nil || count != image.PlanDrafts.Counts[table.Name] {
			t.Fatalf("draft %s stream disagreed with the projection: %d %v", table.Name, count, err)
		}
	}
}
