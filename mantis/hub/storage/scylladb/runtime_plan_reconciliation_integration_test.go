//go:build scylladb_integration

// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"reflect"
	"testing"

	"mantis.local/mantis/hub/storage"
)

func TestLiveScyllaTenantReconcilesPlanImportAfterHeadAdvances(t *testing.T) {
	faults, writer, peer := liveRuntimeRaceStores(t)
	project, other := setupRuntimeFixture(t, writer)
	_, keys := testGraphStorage(t)
	writer.contentKeys, peer.contentKeys = keys, keys
	ctx := t.Context()
	const change = "staged-native"
	const tasks = "- [ ] 1.1 Verify the project.\r\n"
	const design = "Design version one.\n"
	const updated = "Design version two.\n"
	proof := func(text string) storage.PlanStageFileProof {
		return storage.PlanStageFileProof{Size: len(text), SHA256: contentRef([]byte(text))}
	}
	bundle := storage.PlanBundleInput{Project: project.Project, Change: change, Goal: "Verify a staged project."}
	stageInput := storage.PlanStageInput{Bundle: bundle, RequestID: "create-native-stage",
		FileProofs: map[string]storage.PlanStageFileProof{"tasks.md": proof(tasks), "design.md": proof(design)}}
	cursor := liveProjectCursor(t, peer, project)
	stage, err := writer.StartRuntimePlanStage(ctx, project, testOwnerBearer, stageInput)
	if err != nil {
		t.Fatal(err)
	}
	ref := storage.PlanStageRef{Project: project.Project, Change: change, StageID: stage.StageID}
	compile := fixturePlanCompiler(t, project)
	compileCount := 0
	countedCompile := func(in storage.PlanBundleInput) (storage.RuntimePlanImport, []storage.ImportFile, []storage.ImportTaskDiff, error) {
		compileCount++
		return compile(in)
	}
	upload := func(s *TenantStore, path, content string) error {
		return s.PutRuntimePlanStageFile(ctx, project, testOwnerBearer, ref, path, []byte(content), stageInput.FileProofs[path])
	}
	faults.failBefore = context.DeadlineExceeded
	err = upload(writer, "design.md", design)
	assertRuntimeFault(t, err, "COMMIT_UNKNOWN")
	if err := upload(peer, "tasks.md", tasks); err != nil {
		t.Fatal(err)
	}
	_, err = peer.PreviewRuntimePlanStage(ctx, project, testOwnerBearer, ref, countedCompile)
	assertRuntimeFault(t, err, "CONFLICT")
	if compileCount != 0 {
		t.Fatal("the unconfirmed upload appeared in a preview")
	}
	advance := func(label string) func() error {
		return func() error {
			if _, err := peer.CreateRuntimeTasks(ctx, taskBatch(other, testOwnerBearer, label)); err != nil {
				t.Fatal(err)
			}
			return context.DeadlineExceeded
		}
	}
	faults.interruptResult = advance("after-native-upload")
	if err := upload(writer, "design.md", design); err != nil {
		t.Fatalf("uploaded file did not recover the committed acknowledgment: %v", err)
	}
	if err := upload(peer, "design.md", design); err != nil {
		t.Fatal(err)
	}
	assertRuntimeFault(t, upload(peer, "design.md", updated), "CONFLICT")

	previewStage := func(s *TenantStore) (storage.PlanImportPreview, error) {
		return s.PreviewRuntimePlanStage(ctx, project, testOwnerBearer, ref, countedCompile)
	}
	faults.failBefore = context.DeadlineExceeded
	_, err = previewStage(writer)
	assertRuntimeFault(t, err, "COMMIT_UNKNOWN")
	if compileCount != 1 {
		t.Fatalf("reconciliation recompiled an unpublished preview: %d", compileCount)
	}
	history, err := peer.ListRuntimePlanImports(ctx, project, testOwnerBearer, change)
	if err != nil || len(history) != 0 {
		t.Fatalf("unconfirmed preview appeared in history: %v", err)
	}
	faults.interruptResult = advance("after-native-preview")
	preview := requireRuntimeCommandReceipt(t, writer, peer, "staged preview", previewStage)
	if compileCount != 2 || len(preview.Files) != 2 || preview.ExpectedPlanVersion != 0 {
		t.Fatalf("preview repeated compilation or returned the wrong files: %d, %+v", compileCount, preview)
	}
	if err := upload(peer, "design.md", design); err != nil {
		t.Fatalf("sealed preview lost confirmation of its upload: %v", err)
	}
	_, err = peer.PreviewRuntimePlanStage(ctx, project, testAgentBearer, ref, countedCompile)
	assertRuntimeFault(t, err, "FORBIDDEN")

	apply := func(view storage.PlanImportPreview) storage.ApplyPlanBundleInput {
		return storage.ApplyPlanBundleInput{Project: project.Project, Change: change, ImportID: view.ImportID,
			ManifestSHA256: view.ManifestSHA256, ExpectedPlanVersion: &view.ExpectedPlanVersion}
	}
	var second storage.RuntimePlanPublication
	faults.interruptResult = func() error {
		bundle.Files = map[string]string{"tasks.md": tasks, "design.md": updated}
		next, err := peer.PreviewRuntimePlanBundle(ctx, project, testOwnerBearer, bundle, compile)
		if err != nil {
			t.Fatal(err)
		}
		second, err = peer.ApplyRuntimePlanBundle(ctx, project, testOwnerBearer, apply(next), compile)
		if err != nil || second.PlanVersion != 2 {
			t.Fatalf("publish the later document version: %v", err)
		}
		return context.DeadlineExceeded
	}
	_, err = writer.ApplyRuntimePlanBundle(ctx, project, testOwnerBearer, apply(preview), compile)
	assertRuntimeFault(t, err, "COMMIT_UNKNOWN")
	first, err := peer.ApplyRuntimePlanBundle(ctx, project, testOwnerBearer, apply(preview), compile)
	if err != nil || first.PlanVersion != 1 || first.ImportID != preview.ImportID || len(first.Tasks) != 1 ||
		len(second.Tasks) != 1 || first.Tasks[0].ID != second.Tasks[0].ID || len(first.Documents) != 2 || len(second.Documents) != 2 {
		t.Fatalf("lost publish response changed the plan or original task identity: %v", err)
	}
	for _, version := range []struct {
		result storage.RuntimePlanPublication
		body   string
	}{{first, design}, {second, updated}} {
		for _, doc := range version.result.Documents {
			if doc.Name == "design.md" {
				saved, err := peer.ReadRuntimePlanDocument(ctx, project, testOwnerBearer, doc.DocumentRef)
				if err != nil || string(saved.Content) != version.body {
					t.Fatalf("publication lost the original document version: %v", err)
				}
			}
		}
	}
	history, err = peer.ListRuntimePlanImports(ctx, project, testOwnerBearer, change)
	if err != nil || len(history) != 2 || history[0].PublishedVersion != 2 || history[1].PublishedVersion != 1 {
		t.Fatalf("replay created another plan version: %+v (%v)", history, err)
	}

	legacy := checklistImport(t, project, "native-checklist", tasks, false)
	legacy.RequestID = "first-checklist"
	importPlan := func(s *TenantStore) ([]storage.RuntimeTask, error) { return s.ImportRuntimePlan(ctx, legacy) }
	var laterTasks []storage.RuntimeTask
	faults.interruptResult = func() error {
		input := checklistImport(t, project, legacy.Change, tasks+"- [ ] 1.2 Read the release notes.\r\n", false)
		input.RequestID = "second-checklist"
		var err error
		laterTasks, err = peer.ImportRuntimePlan(ctx, input)
		if err != nil {
			t.Fatal(err)
		}
		return context.DeadlineExceeded
	}
	checklist := requireRuntimeCommandReceipt(t, writer, peer, "direct checklist import", importPlan)
	if len(checklist) != 1 || len(laterTasks) != 2 || checklist[0].ID != laterTasks[0].ID {
		t.Fatal("checklist replay lost the original receipt or the newly added task")
	}
	legacy.Goal = "Different goal for the same key."
	_, err = importPlan(peer)
	assertRuntimeFault(t, err, "CONFLICT")

	conflict := storage.PlanImportConflict{ID: "plan-conflict", Phase: "apply", SourceID: second.ImportID, Code: "CONFLICT",
		Message: "The plan needs another review."}
	if err := writer.RecordRuntimePlanConflict(ctx, project, testOwnerBearer, change, conflict); err != nil {
		t.Fatal(err)
	}
	review := storage.ReviewPlanImportConflictInput{PlanImportHistoryInput: storage.PlanImportHistoryInput{Project: project.Project, Change: change},
		ID: conflict.ID, RequestID: "review-plan-conflict"}
	faults.interruptResult = func() error {
		if err := peer.RecordRuntimePlanConflict(ctx, project, testOwnerBearer, change, conflict); err != nil {
			t.Fatal(err)
		}
		return context.DeadlineExceeded
	}
	err = writer.ReviewRuntimePlanConflict(ctx, project, testOwnerBearer, review)
	assertRuntimeFault(t, err, "COMMIT_UNKNOWN")
	if err := peer.ReviewRuntimePlanConflict(ctx, project, testOwnerBearer, review); err != nil {
		t.Fatal(err)
	}
	pending, err := peer.ListRuntimePlanConflicts(ctx, project, testOwnerBearer, change)
	if err != nil || len(pending) != 1 || pending[0].ID != conflict.ID {
		t.Fatalf("old review receipt closed a recurring conflict: %+v (%v)", pending, err)
	}
	page, err := peer.ReadRuntimeProjectEvents(ctx, project, testOwnerBearer, cursor, true)
	if err != nil {
		t.Fatal(err)
	}
	var kinds []string
	for _, event := range page.Items {
		kinds = append(kinds, event.Kind)
	}
	want := []string{storage.PlanStageStartedEvent, "plan_imported", "plan_imported", "plan_imported", "plan_imported", storage.PlanConflictReviewEvent}
	if !reflect.DeepEqual(kinds, want) {
		t.Fatalf("recovery changed the project event stream: %v, want %v", kinds, want)
	}
	t.Log("Upload, staged preview and checklist replies recovered; original publication and conflict receipt replayed across sessions")
}
