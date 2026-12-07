//go:build scylladb_integration

// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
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
	advance := func(label string) func() error {
		return func() error {
			if _, err := peer.CreateRuntimeTasks(ctx, taskBatch(other, testOwnerBearer, label)); err != nil {
				t.Fatal(err)
			}
			return context.DeadlineExceeded
		}
	}
	faults.interruptResult = advance("after-native-stage-creation")
	stage := requireRuntimeCommandReceipt(t, writer, peer, "stage creation", func(s *TenantStore) (storage.PlanStage, error) {
		return s.StartRuntimePlanStage(ctx, project, testOwnerBearer, stageInput)
	})
	if stage.StageID == "" {
		t.Fatal("stage creation did not recover its original identifier")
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
	err := upload(writer, "design.md", design)
	assertRuntimeFault(t, err, "COMMIT_UNKNOWN")
	if err := upload(peer, "tasks.md", tasks); err != nil {
		t.Fatal(err)
	}
	_, err = peer.PreviewRuntimePlanStage(ctx, project, testOwnerBearer, ref, countedCompile)
	assertRuntimeFault(t, err, "CONFLICT")
	if compileCount != 0 {
		t.Fatal("the unconfirmed upload appeared in a preview")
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
	first, err := writer.ApplyRuntimePlanBundle(ctx, project, testOwnerBearer, apply(preview), compile)
	if err != nil || first.PlanVersion != 1 || first.ImportID != preview.ImportID || len(first.Tasks) != 1 ||
		len(second.Tasks) != 1 || first.Tasks[0].ID != second.Tasks[0].ID || len(first.Documents) != 2 || len(second.Documents) != 2 {
		t.Fatalf("lost publish response changed the plan or original task identity: %v", err)
	}
	if replay, err := peer.ApplyRuntimePlanBundle(ctx, project, testOwnerBearer, apply(preview), compile); err != nil || !reflect.DeepEqual(replay, first) {
		t.Fatalf("peer replay changed the original publication: %v", err)
	}
	beforeMismatch := liveProjectCursor(t, peer, project)
	changed := apply(preview)
	changed.ExpectedPlanVersion = &second.PlanVersion
	_, err = peer.ApplyRuntimePlanBundle(ctx, project, testOwnerBearer, changed, compile)
	if !storage.IsReceiptParameterConflict(err) || liveProjectCursor(t, peer, project) != beforeMismatch {
		t.Fatalf("altered replay was not rejected without advancing the project: %v", err)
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

	const entries = 48
	var legacyChecklist strings.Builder
	for i := 1; i <= entries; i++ {
		legacyChecklist.WriteString(fmt.Sprintf("- [ ] 1.%d Task %02d %s\n", i, i, strings.Repeat("detail ", 430)))
	}
	legacy := checklistImport(t, project, "native-checklist", legacyChecklist.String(), false)
	legacy.RequestID = "first-checklist"
	importPlan := func(s *TenantStore) ([]storage.RuntimeTask, error) { return s.ImportRuntimePlan(ctx, legacy) }
	var laterTasks []storage.RuntimeTask
	faults.interruptResult = func() error {
		input := checklistImport(t, project, legacy.Change, legacyChecklist.String()+"- [ ] 1.49 Read the release notes.\n", false)
		input.RequestID = "second-checklist"
		var err error
		laterTasks, err = peer.ImportRuntimePlan(ctx, input)
		if err != nil {
			t.Fatal(err)
		}
		return context.DeadlineExceeded
	}
	checklist := requireRuntimeCommandReceipt(t, writer, peer, "direct checklist import", importPlan)
	if len(checklist) != entries || len(laterTasks) != entries+1 || checklist[0].ID != laterTasks[0].ID {
		t.Fatal("checklist replay lost the original receipt or the newly added task")
	}
	receiptRoot, err := peer.OpenSnapshot(ctx, project.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	partKey := storage.CommandKey{Project: project.Project, Principal: "@owner", Kind: storage.ChecklistImportPartPrefix + "1", RequestID: legacy.RequestID}
	part, found, readErr := record[storage.Receipt](ctx, receiptRoot, credentialReceiptKey(partKey))
	closeErr := receiptRoot.Close(ctx)
	if readErr != nil || closeErr != nil || !found || !storage.ValidChecklistImportReceipt(partKey, part) {
		t.Fatalf("the original checklist did not persist its second response fragment: %v %v", readErr, closeErr)
	}
	t.Log("ScyllaDB recovered every original checklist fragment after a peer appended another task")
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
	if err := writer.ReviewRuntimePlanConflict(ctx, project, testOwnerBearer, review); err != nil {
		t.Fatalf("review did not recover the first acknowledgment: %v", err)
	}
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
	t.Log("Stage creation, upload, preview, publication, checklist and conflict replies recovered across sessions; six unique events verified")
}

func TestLiveScyllaTenantReconcilesInlinePreviewAfterPlanVersionAdvances(t *testing.T) {
	t.Run("unkeyed", func(t *testing.T) {
		verifyLiveInlinePreviewAfterPlanVersionAdvances(t, "")
	})
	t.Run("keyed", func(t *testing.T) {
		verifyLiveInlinePreviewAfterPlanVersionAdvances(t, "original-inline")
	})
}

func verifyLiveInlinePreviewAfterPlanVersionAdvances(t *testing.T, request string) {
	t.Helper()
	faults, writer, peer := liveRuntimeRaceStores(t)
	project, _ := setupRuntimeFixture(t, writer)
	_, keys := testGraphStorage(t)
	writer.contentKeys, peer.contentKeys = keys, keys
	ctx := t.Context()
	cursor := liveProjectCursor(t, peer, project)
	const change = "inline-recovery"
	const checklist = "- [ ] 1.1 Verify the original task.\n"
	original := storage.PlanBundleInput{Project: project.Project, Change: change, RequestID: request, Files: map[string]string{
		"tasks.md": checklist, "design.md": "First design.\n",
	}}
	compile := fixturePlanCompiler(t, project)
	compilations := 0
	countedCompile := func(in storage.PlanBundleInput) (storage.RuntimePlanImport, []storage.ImportFile, []storage.ImportTaskDiff, error) {
		compilations++
		if in.RequestID != "" {
			t.Fatal("request ID reached the plan compiler")
		}
		return compile(in)
	}
	apply := func(preview storage.PlanImportPreview) storage.RuntimePlanPublication {
		t.Helper()
		result, err := peer.ApplyRuntimePlanBundle(ctx, project, testOwnerBearer, storage.ApplyPlanBundleInput{
			Project: project.Project, Change: change, ImportID: preview.ImportID, ManifestSHA256: preview.ManifestSHA256,
			ExpectedPlanVersion: &preview.ExpectedPlanVersion,
		}, compile)
		if err != nil {
			t.Fatalf("could not advance plan during reconciliation fixture: %v", err)
		}
		return result
	}
	var committed storage.PlanImportPreview
	faults.interruptResult = func() error {
		var err error
		committed, err = peer.PreviewRuntimePlanBundle(ctx, project, testOwnerBearer, original, compile)
		if err != nil || committed.ExpectedPlanVersion != 0 {
			t.Fatalf("peer could not read the first committed preview: %v", err)
		}
		first := apply(committed)
		later := original
		later.RequestID = ""
		later.Files = map[string]string{"tasks.md": checklist, "design.md": "Second design.\n"}
		preview, err := peer.PreviewRuntimePlanBundle(ctx, project, testOwnerBearer, later, compile)
		if err != nil || preview.ExpectedPlanVersion != 1 {
			t.Fatalf("peer could not preview the second plan: %v", err)
		}
		second := apply(preview)
		if first.PlanVersion != 1 || second.PlanVersion != 2 || len(first.Tasks) != 1 || len(second.Tasks) != 1 || first.Tasks[0].ID != second.Tasks[0].ID {
			t.Fatal("the competing publications lost the original task identity")
		}
		return context.DeadlineExceeded
	}
	got, err := writer.PreviewRuntimePlanBundle(ctx, project, testOwnerBearer, original, countedCompile)
	if err != nil || !reflect.DeepEqual(got, committed) || compilations != 1 {
		t.Fatalf("lost reply did not restore the original inline preview: %d compilations, %v", compilations, err)
	}
	if request != "" {
		replayed, err := peer.PreviewRuntimePlanBundle(ctx, project, testOwnerBearer, original, countedCompile)
		if err != nil || !reflect.DeepEqual(replayed, committed) || compilations != 1 {
			t.Fatalf("peer did not replay the original keyed preview without recompiling: %v", err)
		}
		changed := original
		changed.Goal = "Invalid reuse"
		if _, err := peer.PreviewRuntimePlanBundle(ctx, project, testOwnerBearer, changed, countedCompile); !storage.IsReceiptParameterConflict(err) {
			t.Fatalf("changed input did not conflict: %v", err)
		}
	}
	history, err := peer.ListRuntimePlanImports(ctx, project, testOwnerBearer, change)
	if err != nil || len(history) != 2 || history[0].PublishedVersion != 2 || history[1].PublishedVersion != 1 || history[1].ImportID != got.ImportID {
		t.Fatalf("preview reconciliation created another history entry: %+v (%v)", history, err)
	}
	page, err := peer.ReadRuntimeProjectEvents(ctx, project, testOwnerBearer, cursor, true)
	if err != nil || len(page.Items) != 2 || page.Next != cursor+2 || page.Items[0].Kind != "plan_imported" || page.Items[1].Kind != "plan_imported" {
		t.Fatalf("preview reconciliation changed the project event stream: %+v (%v)", page, err)
	}
	t.Log("Original inline preview recovered after two published plan versions with one original compilation")
}

func TestLiveScyllaTenantReconcilesConflictObservationAfterHeadAdvances(t *testing.T) {
	faults, writer, peer := liveRuntimeRaceStores(t)
	project, other := setupRuntimeFixture(t, writer)
	_, keys := testGraphStorage(t)
	writer.contentKeys, peer.contentKeys = keys, keys
	ctx := t.Context()
	const change = "native-conflict-observation"
	conflict := storage.PlanImportConflict{ID: "observed-conflict", Phase: "apply", SourceID: "original-preview",
		Code: "VERSION_CONFLICT", Message: "The inspected plan changed."}
	record := func(store *TenantStore) error {
		return store.RecordRuntimePlanConflict(ctx, project, testOwnerBearer, change, conflict)
	}
	pending := func(want int) []storage.PlanImportConflict {
		t.Helper()
		out, err := peer.ListRuntimePlanConflicts(ctx, project, testOwnerBearer, change)
		if err != nil || len(out) != want {
			t.Fatalf("expected %d pending conflicts, got %+v (%v)", want, out, err)
		}
		return out
	}
	cursor := liveProjectCursor(t, peer, project)
	faults.interruptResult = func() error {
		if _, err := peer.CreateRuntimeTasks(ctx, taskBatch(other, testOwnerBearer, "advance-after-observation")); err != nil {
			t.Fatal(err)
		}
		return context.DeadlineExceeded
	}
	if err := record(writer); err != nil {
		t.Fatalf("the original observation could not be confirmed after the root advanced: %v", err)
	}
	if first := pending(1)[0]; first.ID != conflict.ID || first.Message != conflict.Message {
		t.Fatalf("did not recover the original pending conflict: %+v", first)
	}

	review := storage.ReviewPlanImportConflictInput{PlanImportHistoryInput: storage.PlanImportHistoryInput{Project: project.Project, Change: change},
		ID: conflict.ID, RequestID: "review-in-flight-observation"}
	faults.interruptResult = func() error {
		if err := peer.ReviewRuntimePlanConflict(ctx, project, testOwnerBearer, review); err != nil {
			t.Fatal(err)
		}
		return context.DeadlineExceeded
	}
	if err := record(writer); err != nil {
		t.Fatalf("a later review should still confirm the same observation: %v", err)
	}
	pending(0)

	var replacement storage.PlanImportConflict
	faults.interruptResult = func() error {
		if err := record(peer); err != nil {
			t.Fatal(err)
		}
		replacement = pending(1)[0]
		return context.DeadlineExceeded
	}
	assertRuntimeFault(t, record(writer), "COMMIT_UNKNOWN")
	if got := pending(1)[0]; got != replacement {
		t.Fatalf("the uncertain original call modified the replacement: got %+v, want %+v", got, replacement)
	}
	if err := peer.ReviewRuntimePlanConflict(ctx, project, testOwnerBearer, review); err != nil {
		t.Fatal(err)
	}
	pending(1)
	events, err := peer.ReadRuntimeProjectEvents(ctx, project, testOwnerBearer, cursor, true)
	if err != nil || len(events.Items) != 1 || events.Items[0].Kind != storage.PlanConflictReviewEvent {
		t.Fatalf("reconciliation or repeated review published unexpected events: %+v (%v)", events.Items, err)
	}
	t.Log("Conflict observation recovered after a newer head and review; identical replacement retained without confirming the original write")
}

func TestLiveScyllaTenantReplaysOpenSpecAfterWriteFreeze(t *testing.T) {
	faults, writer, peer := liveRuntimeRaceStores(t)
	project, _ := setupRuntimeFixture(t, writer)
	_, keys := testGraphStorage(t)
	writer.contentKeys, peer.contentKeys = keys, keys
	ctx := t.Context()
	const tasks = "- [ ] 1.1 Replay the committed plan.\n"
	const design = "An upload which was never committed.\n"
	proof := func(text string) storage.PlanStageFileProof {
		return storage.PlanStageFileProof{Size: len(text), SHA256: contentRef([]byte(text))}
	}
	manifest := storage.PlanStageInput{Bundle: storage.PlanBundleInput{Project: project.Project, Change: "pending-stage"},
		FileProofs: map[string]storage.PlanStageFileProof{"tasks.md": proof(tasks), "design.md": proof(design)}, RequestID: "start-frozen-stage"}
	stage, err := writer.StartRuntimePlanStage(ctx, project, testOwnerBearer, manifest)
	if err != nil {
		t.Fatal(err)
	}
	ref := storage.PlanStageRef{Project: project.Project, Change: manifest.Bundle.Change, StageID: stage.StageID}
	upload := func(s *TenantStore, token, name, body string) error {
		return s.PutRuntimePlanStageFile(ctx, project, token, ref, name, []byte(body), proof(body))
	}
	if err := upload(writer, testOwnerBearer, "tasks.md", tasks); err != nil {
		t.Fatal(err)
	}

	compile := fixturePlanCompiler(t, project)
	compilations := 0
	counted := func(in storage.PlanBundleInput) (storage.RuntimePlanImport, []storage.ImportFile, []storage.ImportTaskDiff, error) {
		compilations++
		return compile(in)
	}
	in := storage.PlanBundleInput{Project: project.Project, Change: "frozen-publication", RequestID: "preview-frozen-plan",
		Files: map[string]string{"tasks.md": tasks}}
	preview, err := writer.PreviewRuntimePlanBundle(ctx, project, testOwnerBearer, in, counted)
	if err != nil {
		t.Fatal(err)
	}
	request := storage.ApplyPlanBundleInput{Project: project.Project, Change: in.Change, ImportID: preview.ImportID,
		ManifestSHA256: preview.ManifestSHA256, ExpectedPlanVersion: &preview.ExpectedPlanVersion}

	// Lose the successful CAS reply and cancel before the original caller can reconcile.
	call, cancel := context.WithCancel(ctx)
	defer cancel()
	faults.interruptResult = func() error {
		cancel()
		return context.Canceled
	}
	unconfirmed, err := writer.ApplyRuntimePlanBundle(call, project, testOwnerBearer, request, counted)
	assertRuntimeFault(t, err, "COMMIT_UNKNOWN")
	if unconfirmed.ImportID != "" || compilations != 2 {
		t.Fatalf("canceled publication returned an unconfirmed result: %+v", unconfirmed)
	}
	if _, err := peer.BeginTenantWriteFreeze(ctx, project.Tenant, "freeze-after-publication"); !errors.Is(err, ErrTenantWritesInFlight) {
		t.Fatalf("an unresolved write must prevent freezing: %v", err)
	}
	witnesses, err := peer.ListTenantPublications(ctx, project.Tenant)
	if err != nil || len(witnesses) != 1 {
		t.Fatalf("expected one pending publication witness: %+v %v", witnesses, err)
	}
	recovery, err := peer.RecoverTenantPublication(ctx, witnesses[0].Pin)
	if err != nil || recovery.Outcome != publicationPublished {
		t.Fatalf("the peer could not confirm the committed publication: %+v %v", recovery, err)
	}
	freeze, err := peer.BeginTenantWriteFreeze(ctx, project.Tenant, "freeze-after-publication")
	if err != nil {
		t.Fatal(err)
	}
	before, err := peer.Read(ctx, project.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	restarted, err := peer.StartRuntimePlanStage(ctx, project, testOwnerBearer, manifest)
	if err != nil || restarted != stage {
		t.Fatalf("frozen stage receipt failed to replay: %+v %v", restarted, err)
	}
	if err := upload(peer, testOwnerBearer, "tasks.md", tasks); err != nil {
		t.Fatalf("frozen committed upload failed to replay: %v", err)
	}
	replayedPreview, err := peer.PreviewRuntimePlanBundle(ctx, project, testOwnerBearer, in, counted)
	if err != nil || !reflect.DeepEqual(replayedPreview, preview) {
		t.Fatalf("frozen preview did not return its original view: %v", err)
	}
	published, err := peer.ApplyRuntimePlanBundle(ctx, project, testOwnerBearer, request, counted)
	if err != nil || published.ImportID != preview.ImportID || published.PlanVersion != 1 || len(published.Tasks) != 1 || compilations != 2 {
		t.Fatalf("frozen publication did not return its original result: %+v %v", published, err)
	}
	replayedPublication, err := writer.ApplyRuntimePlanBundle(ctx, project, testOwnerBearer, request, counted)
	if err != nil || !reflect.DeepEqual(replayedPublication, published) {
		t.Fatalf("a second session did not return the same publication: %v", err)
	}
	assertRuntimeFault(t, upload(peer, testAgentBearer, "tasks.md", tasks), "FORBIDDEN")
	assertRuntimeFault(t, upload(peer, testOwnerBearer, "tasks.md", design), "CONFLICT")
	if err := upload(peer, testOwnerBearer, "design.md", design); !errors.Is(err, ErrTenantWriteFrozen) {
		t.Fatalf("new upload should be frozen: %v", err)
	}
	manifest.RequestID = "new-stage-receipt"
	if _, err := peer.StartRuntimePlanStage(ctx, project, testOwnerBearer, manifest); !errors.Is(err, ErrTenantWriteFrozen) {
		t.Fatalf("new stage receipt should be frozen: %v", err)
	}

	after, err := peer.Read(ctx, project.Tenant)
	if err != nil || !sameTenantHeadPosition(after.head, before.head) || compilations != 2 {
		t.Fatalf("frozen retry moved the tenant head or reran the compiler: %v", err)
	}
	active, err := peer.CurrentTenantWriteFreeze(ctx, project.Tenant)
	if err != nil || active == nil || *active != freeze {
		t.Fatalf("frozen replay changed the stop-write fence: %v", err)
	}
}
