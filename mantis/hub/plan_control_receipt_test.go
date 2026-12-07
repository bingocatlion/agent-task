// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"mantis.local/mantis/hub/storage/sqlite"
)

func TestPlanConflictObservation_ConfirmsCommittedRecordAfterPeerReview(t *testing.T) {
	ctx := t.Context()
	writer, peer, loseCommitReply, owner := openProjectEnrollmentReceiptFixture(t)
	const project, change = "conflict-observation", "verify-review"
	if _, err := writer.CreateProject(ctx, owner, Project{ID: project}); err != nil {
		t.Fatal(err)
	}
	scope := PlanImportHistoryInput{Project: project, Change: change}
	original := fault("VERSION_CONFLICT", "Review the current plan before publishing.")
	var peerWriter *sql.Tx
	faulted := loseCommitReply(func() {
		pending, err := peer.PlanImportConflicts(ctx, owner, scope)
		if err != nil || len(pending) != 1 || pending[0].Message != PublicFault(original).Message {
			t.Fatalf("peer did not read the recorded conflict: %d (%v)", len(pending), err)
		}
		if _, err := peer.ReviewPlanImportConflict(ctx, owner, ReviewPlanImportConflictInput{PlanImportHistoryInput: scope,
			ID: pending[0].ID, RequestID: "review-recorded-conflict"}); err != nil {
			t.Fatal(err)
		}
		peerWriter, err = peer.db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = peerWriter.Rollback() })
	})
	result := faulted.reportPlanImportConflict(ctx, owner, project, change, "apply", "preview", original)
	var causes interface{ Unwrap() []error }
	if !errors.As(result, &causes) || len(causes.Unwrap()) != 1 || !errors.Is(result, original) {
		t.Fatalf("a committed observation added an unknown write outcome to the original plan conflict: %v", result)
	}
	if err := peerWriter.Rollback(); err != nil {
		t.Fatal(err)
	}
	pending, err := peer.PlanImportConflicts(ctx, owner, scope)
	if err != nil || len(pending) != 0 {
		t.Fatalf("reconciliation reopened a reviewed conflict: %d (%v)", len(pending), err)
	}

	faulted = loseCommitReply(func() {
		if err := peer.reportPlanImportConflict(ctx, owner, project, change, "apply", "preview", original); !errors.Is(err, original) {
			t.Fatalf("could not record the newer occurrence: %v", err)
		}
	})
	result = faulted.reportPlanImportConflict(ctx, owner, project, change, "apply", "preview", original)
	if !errors.As(result, &causes) || len(causes.Unwrap()) != 2 || PublicFault(causes.Unwrap()[1]).Code != "COMMIT_UNKNOWN" {
		t.Fatalf("a newer observation incorrectly confirmed the original write: %v", result)
	}
	pending, err = peer.PlanImportConflicts(ctx, owner, scope)
	if err != nil || len(pending) != 1 || pending[0].Message != PublicFault(original).Message {
		t.Fatalf("the newer observation is not pending: %d (%v)", len(pending), err)
	}
}

func TestPlanStageCreation_RecoversOriginalStageAfterPlanPublishes(t *testing.T) {
	ctx := t.Context()
	writer, peer, fail, owner := openProjectEnrollmentReceiptFixture(t)
	const project, change = "plan-stage-receipt", "publish-proposal"
	if _, err := writer.CreateProject(ctx, owner, Project{ID: project}); err != nil {
		t.Fatal(err)
	}
	const checklist = "## 1 Work\n\n- [ ] 1.1 Confirm the plan stage\n"
	stageInput := PlanStageInput{Bundle: PlanBundleInput{Project: project, Change: change},
		FileProofs: map[string]PlanStageFileProof{"tasks.md": {SHA256: hash(checklist), Size: len(checklist)}}}
	input := stageInput
	input.RequestID = "original-stage"
	requestCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	if result, err := fail(cancel).StartPlanStage(requestCtx, owner, input); requestCtx.Err() != context.Canceled ||
		PublicFault(err).Code != "COMMIT_UNKNOWN" || result.StageID != "" {
		t.Fatalf("canceled stage request returned an unconfirmed result: %+v (%v)", result, err)
	}
	original := postPlanControl(t, peer, "/openspec/stages", input, 200, `"stage_id"`)
	var stage PlanStage
	if err := json.Unmarshal([]byte(original), &stage); err != nil || stage.StageID == "" {
		t.Fatalf("expected a durable stage: %s (%v)", original, err)
	}
	ref := PlanStageRef{Project: project, Change: change, StageID: stage.StageID}
	if _, err := writer.PutPlanStageFile(ctx, owner, PutPlanStageFileInput{PlanStageRef: ref, Path: "tasks.md",
		ContentBase64: base64.StdEncoding.EncodeToString([]byte(checklist))}); err != nil {
		t.Fatal(err)
	}
	preview, err := writer.PreviewPlanStage(ctx, owner, ref)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := writer.ApplyPlanBundle(ctx, owner, ApplyPlanBundleInput{Project: project, Change: change, ImportID: preview.ImportID,
		ManifestSHA256: preview.ManifestSHA256, ExpectedPlanVersion: &preview.ExpectedPlanVersion}); err != nil {
		t.Fatal(err)
	}
	latest, err := writer.StartPlanStage(ctx, owner, stageInput)
	if err != nil || latest.StageID == stage.StageID {
		t.Fatalf("expected a new stage scoped to the updated plan version: %+v (%v)", latest, err)
	}
	if replay := postPlanControl(t, peer, "/openspec/stages", input, 200, stage.StageID); replay != original {
		t.Fatalf("historical request changed its original stage: %s", replay)
	}
	input.Bundle.Goal = "Changed import parameters"
	postPlanControl(t, peer, "/openspec/stages", input, 409, "CONFLICT")
}

func TestPlanStage_ReplaysCommittedUploadAndPreviewAfterDisconnect(t *testing.T) {
	for _, operation := range []string{"files", "preview"} {
		t.Run(operation, func(t *testing.T) {
			// given
			ctx := t.Context()
			writer, peer, fail, owner := openProjectEnrollmentReceiptFixture(t)
			const project, change = "resume-open-spec", "transfer-plan"
			if _, err := writer.CreateProject(ctx, owner, Project{ID: project}); err != nil {
				t.Fatal(err)
			}
			const checklist = "- [ ] 1.1 Resume the staged plan without a duplicate\n"
			digest := hash(checklist)
			stage, err := writer.StartPlanStage(ctx, owner, PlanStageInput{Bundle: PlanBundleInput{Project: project, Change: change},
				RequestID: "original-stage", FileProofs: map[string]PlanStageFileProof{"tasks.md": {SHA256: digest, Size: len(checklist)}}})
			if err != nil {
				t.Fatal(err)
			}
			ref := PlanStageRef{Project: project, Change: change, StageID: stage.StageID}
			file := PutPlanStageFileInput{PlanStageRef: ref, Path: "tasks.md", ContentBase64: base64.StdEncoding.EncodeToString([]byte(checklist))}
			var input any = file
			if operation == "preview" {
				if _, err := writer.PutPlanStageFile(ctx, owner, file); err != nil {
					t.Fatal(err)
				}
				input = ref
			}
			route := "/openspec/stages/" + operation
			requestCtx, cancel := context.WithCancel(ctx)
			defer cancel()

			// when
			broken := fail(cancel)
			if operation == "files" {
				_, err = broken.PutPlanStageFile(requestCtx, owner, file)
			} else {
				_, err = broken.PreviewPlanStage(requestCtx, owner, ref)
			}
			if requestCtx.Err() != context.Canceled || PublicFault(err).Code != "COMMIT_UNKNOWN" {
				t.Fatalf("canceled request should retain an unknown commit outcome, got %v", err)
			}

			// then
			expectedRows := 1
			if operation == "preview" {
				expectedRows = 0
			}
			var rows int
			if err := peer.db.QueryRowContext(ctx, `SELECT count(*) FROM bundle_stage_files WHERE stage_id=?`, stage.StageID).Scan(&rows); err != nil || rows != expectedRows {
				t.Fatalf("stage did not commit its expected file state: rows=%d, %v", rows, err)
			}
			first := postPlanControl(t, peer, route, input, http.StatusOK, digest)
			if replay := postPlanControl(t, writer, route, input, http.StatusOK, digest); replay != first {
				t.Fatalf("original stage replay changed its result")
			}
			preview, err := peer.PreviewPlanStage(ctx, owner, ref)
			if err != nil || preview.ImportID == "" || len(preview.Files) != 1 || preview.Files[0].SHA256 != digest {
				t.Fatalf("replayed stage lost its preview or file: %v", err)
			}
			if history, err := peer.PlanImportHistory(ctx, owner, PlanImportHistoryInput{Project: project, Change: change}); err != nil ||
				len(history) != 1 || history[0].ImportID != preview.ImportID || history[0].PublishedVersion != 0 {
				t.Fatalf("expected one unpublished preview: %+v, %v", history, err)
			}
			file.ContentBase64 = base64.StdEncoding.EncodeToString([]byte("different staged body"))
			postPlanControl(t, peer, "/openspec/stages/files", file, http.StatusConflict, "CONFLICT")
		})
	}
}

func TestPlanImportReview_ReplaysOldConfirmationWithoutHidingRecurringConflict(t *testing.T) {
	ctx := t.Context()
	writer, peer, fail, owner := openProjectEnrollmentReceiptFixture(t)
	const project, change = "plan-conflict-receipt", "publish-proposal"
	if _, err := writer.CreateProject(ctx, owner, Project{ID: project}); err != nil {
		t.Fatal(err)
	}
	scope := PlanImportHistoryInput{Project: project, Change: change}
	record := func() PlanImportConflict {
		t.Helper()
		err := writer.reportPlanImportConflict(ctx, owner, project, change, "apply", "example-preview", fault("VERSION_CONFLICT", "Inspect the updated plan."))
		if PublicFault(err).Code != "VERSION_CONFLICT" {
			t.Fatalf("expected a reported import conflict: %v", err)
		}
		rows, err := peer.PlanImportConflicts(ctx, owner, scope)
		if err != nil || len(rows) != 1 {
			t.Fatalf("expected one open conflict, got %+v (%v)", rows, err)
		}
		return rows[0]
	}
	first := record()
	input := ReviewPlanImportConflictInput{PlanImportHistoryInput: scope, ID: first.ID, RequestID: "original-review"}
	const route = "/openspec/import/conflicts/review"
	requestCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	if _, err := fail(cancel).ReviewPlanImportConflict(requestCtx, owner, input); requestCtx.Err() != context.Canceled ||
		PublicFault(err).Code != "COMMIT_UNKNOWN" {
		t.Fatalf("canceled conflict review returned a confirmed result: %v", err)
	}
	if rows, err := peer.PlanImportConflicts(ctx, owner, scope); err != nil || len(rows) != 0 {
		t.Fatalf("the first review did not commit: %+v (%v)", rows, err)
	}
	if again := record(); again.ID != first.ID {
		t.Fatalf("expected the same import conflict to recur: %+v", again)
	}
	postPlanControl(t, peer, route, input, 200, "")
	if rows, err := peer.PlanImportConflicts(ctx, owner, scope); err != nil || len(rows) != 1 || rows[0].ID != first.ID {
		t.Fatalf("historical review hid a current recurring conflict: %+v (%v)", rows, err)
	}
	input.Change = "different-change"
	postPlanControl(t, peer, route, input, 409, "CONFLICT")
}

func postPlanControl(t *testing.T, store *Store, path string, input any, expectedStatus int, expected string) string {
	t.Helper()
	return postPlanControlContext(t, t.Context(), store, path, input, expectedStatus, expected)
}

func postPlanControlContext(t *testing.T, ctx context.Context, store *Store, path string, input any, expectedStatus int, expected string) string {
	t.Helper()
	handler, err := NewHandler(store, ownerCommandReceiptFixtureKey)
	if err != nil {
		t.Fatal(err)
	}
	body, err := json.Marshal(input)
	if err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequestWithContext(ctx, http.MethodPost, APIPrefix+path, strings.NewReader(string(body)))
	request.Header.Set("Authorization", "Bearer "+ownerCommandReceiptFixtureKey)
	request.Header.Set("Content-Type", "application/json")
	response := &httptest.ResponseRecorder{Body: new(bytes.Buffer)}
	handler.ServeHTTP(response, request)
	result := response.Body.String()
	if response.Code != expectedStatus || (expectedStatus == 0 && result != "") || (expected != "" && !strings.Contains(result, expected)) {
		t.Fatalf("expected HTTP %d %s, got %d %s", expectedStatus, expected, response.Code, result)
	}
	return result
}

func TestPlanStage_RecoversLiveRequestFromOriginalCommittedState(t *testing.T) {
	ctx := t.Context()
	writer, peer, loseCommitReply, owner := openProjectEnrollmentReceiptFixture(t)
	const project = "stage-commit-recovery"
	if _, err := writer.CreateProject(ctx, owner, Project{ID: project}); err != nil {
		t.Fatal(err)
	}
	const checklist = "- [ ] 1.1 Verify the committed plan\n"
	digest := hash(checklist)
	for _, step := range []string{"files", "preview"} {
		t.Run(step, func(t *testing.T) {
			// given
			stage, err := writer.StartPlanStage(ctx, owner, PlanStageInput{Bundle: PlanBundleInput{Project: project, Change: step},
				RequestID: "stage-" + step, FileProofs: map[string]PlanStageFileProof{"tasks.md": {SHA256: digest, Size: len(checklist)}}})
			if err != nil {
				t.Fatal(err)
			}
			ref := PlanStageRef{Project: project, Change: step, StageID: stage.StageID}
			file := PutPlanStageFileInput{PlanStageRef: ref, Path: "tasks.md", ContentBase64: base64.StdEncoding.EncodeToString([]byte(checklist))}
			var request any = file
			if step == "preview" {
				if _, err := writer.PutPlanStageFile(ctx, owner, file); err != nil {
					t.Fatal(err)
				}
				request = ref
			}
			var original PlanImportPreview
			faulted := loseCommitReply(func() {
				// Complete the stage on a peer before the original call can read back.
				// This retires the uploaded ciphertext and preserves the linked preview.
				original, err = peer.PreviewPlanStage(ctx, owner, ref)
				if err != nil || original.ImportID == "" {
					t.Fatalf("peer could not read the committed stage: %+v (%v)", original, err)
				}
			})

			// when
			route := "/openspec/stages/" + step
			recovered := postPlanControl(t, faulted, route, request, http.StatusOK, digest)

			// then
			if replay := postPlanControl(t, peer, route, request, http.StatusOK, digest); recovered != replay {
				t.Fatal("immediate recovery and peer replay returned different results")
			}
			if step == "preview" && !strings.Contains(recovered, original.ImportID) {
				t.Fatal("recovery returned a different preview")
			}
			var count int
			if err := peer.db.QueryRowContext(ctx, `SELECT count(*) FROM bundle_stage_files WHERE stage_id=?`, stage.StageID).Scan(&count); err != nil || count != 0 {
				t.Fatalf("completed stage regained upload files: %d (%v)", count, err)
			}
		})
	}
	if !t.Failed() {
		t.Log("SQLite recovered live upload and preview replies after peer completion without restoring upload files")
	}
}

func TestInlinePlanPreview_RecoversAfterPeerPublishesTwoVersions(t *testing.T) {
	ctx := t.Context()
	writer, peer, loseCommitReply, owner := openProjectEnrollmentReceiptFixture(t)
	input := inlinePreviewFixture(t, writer, owner, "inline-commit-recovery")
	var committed PlanImportPreview
	faulted := loseCommitReply(func() {
		var err error
		committed, err = peer.PreviewPlanBundle(ctx, owner, input)
		if err != nil || committed.ImportID == "" || committed.ExpectedPlanVersion != 0 {
			t.Fatalf("peer could not read the original preview: %+v (%v)", committed, err)
		}
		publishInlinePreviewVersions(t, peer, owner, input, committed)
	})

	body := postPlanControl(t, faulted, "/openspec/import/preview", input, http.StatusOK, "")
	var recovered PlanImportPreview
	if err := json.Unmarshal([]byte(body), &recovered); err != nil || recovered.ImportID != committed.ImportID || recovered.ExpectedPlanVersion != 0 {
		t.Fatalf("expected the committed version-zero preview: %s (%v)", body, err)
	}
}

func inlinePreviewFixture(t *testing.T, store *Store, owner Actor, project string) PlanBundleInput {
	t.Helper()
	if _, err := store.CreateProject(t.Context(), owner, Project{ID: project}); err != nil {
		t.Fatal(err)
	}
	return PlanBundleInput{Project: project, Change: "preview-release", Files: map[string]string{
		"tasks.md": "## 1 Work\n\n- [ ] 1.1 Verify the original task\n", "design.md": "First design.\n",
	}}
}

func publishInlinePreviewVersions(t *testing.T, peer *Store, owner Actor, input PlanBundleInput, original PlanImportPreview) {
	t.Helper()
	ctx := t.Context()
	publish := func(preview PlanImportPreview, version int64) {
		t.Helper()
		result, err := peer.ApplyPlanBundle(ctx, owner, ApplyPlanBundleInput{
			Project: input.Project, Change: input.Change, ImportID: preview.ImportID,
			ManifestSHA256: preview.ManifestSHA256, ExpectedPlanVersion: &preview.ExpectedPlanVersion,
		})
		if err != nil || result.PlanVersion != version {
			t.Fatalf("expected published plan %d: %+v (%v)", version, result, err)
		}
	}
	publish(original, 1)
	later := PlanBundleInput{Project: input.Project, Change: input.Change, Files: map[string]string{
		"tasks.md": input.Files["tasks.md"], "design.md": "Second design.\n",
	}}
	next, err := peer.PreviewPlanBundle(ctx, owner, later)
	if err != nil || next.ExpectedPlanVersion != 1 {
		t.Fatalf("expected preview based on plan version 1: %+v (%v)", next, err)
	}
	publish(next, 2)
}

func TestInlinePlanPreview_ReplaysCanceledRequestAfterPlanAdvances(t *testing.T) {
	ctx := t.Context()
	writer, peer, loseCommitReply, owner := openProjectEnrollmentReceiptFixture(t)
	input := inlinePreviewFixture(t, writer, owner, "inline-request-receipt")
	input.RequestID = "original-preview"
	requestCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	_, err := loseCommitReply(cancel).PreviewPlanBundle(requestCtx, owner, input)
	if PublicFault(err).Code != "COMMIT_UNKNOWN" {
		t.Fatalf("expected the canceled request to leave a durable receipt: %v", err)
	}
	unkeyed := input
	unkeyed.RequestID = ""
	original, err := peer.PreviewPlanBundle(ctx, owner, unkeyed)
	if err != nil || original.ImportID == "" {
		t.Fatalf("peer could not read the first preview: %+v (%v)", original, err)
	}
	publishInlinePreviewVersions(t, peer, owner, unkeyed, original)

	body := postPlanControl(t, peer, "/openspec/import/preview", input, http.StatusOK, original.ImportID)
	var recovered PlanImportPreview
	if err := json.Unmarshal([]byte(body), &recovered); err != nil || recovered.ExpectedPlanVersion != 0 ||
		recovered.ManifestSHA256 != original.ManifestSHA256 {
		t.Fatalf("expected the exact original preview: %s (%v)", body, err)
	}
	changed := input
	changed.Goal = "Different input"
	postPlanControl(t, peer, "/openspec/import/preview", changed, http.StatusConflict, "CONFLICT")
	conflicts, err := peer.PlanImportConflicts(ctx, owner, PlanImportHistoryInput{Project: input.Project, Change: input.Change})
	if err != nil || len(conflicts) != 0 {
		t.Fatalf("a request ID collision should not register an import conflict: %+v (%v)", conflicts, err)
	}
	latest, err := peer.PreviewPlanBundle(ctx, owner, unkeyed)
	if err != nil || latest.ImportID == original.ImportID || latest.ExpectedPlanVersion != 2 {
		t.Fatalf("unkeyed preview should use the current plan: %+v (%v)", latest, err)
	}
}

func TestPlanStageCreation_RecoversLiveRequestAfterPeerPublishes(t *testing.T) {
	// given
	ctx := t.Context()
	writer, peer, loseCommitReply, owner := openProjectEnrollmentReceiptFixture(t)
	bundle := inlinePreviewFixture(t, writer, owner, "stage-start-commit-recovery")
	checklist := bundle.Files["tasks.md"]
	stageInput := PlanStageInput{Bundle: PlanBundleInput{Project: bundle.Project, Change: bundle.Change},
		RequestID: "original-stage", FileProofs: map[string]PlanStageFileProof{"tasks.md": {SHA256: hash(checklist), Size: len(checklist)}}}
	var original PlanStage
	faulted := loseCommitReply(func() {
		var err error
		original, err = peer.StartPlanStage(ctx, owner, stageInput)
		if err != nil || original.StageID == "" {
			t.Fatalf("peer did not read the original stage: %+v (%v)", original, err)
		}
		preview, err := peer.PreviewPlanBundle(ctx, owner, bundle)
		if err != nil {
			t.Fatal(err)
		}
		applied, err := peer.ApplyPlanBundle(ctx, owner, ApplyPlanBundleInput{
			Project: bundle.Project, Change: bundle.Change, ImportID: preview.ImportID,
			ManifestSHA256: preview.ManifestSHA256, ExpectedPlanVersion: &preview.ExpectedPlanVersion,
		})
		if err != nil || applied.PlanVersion != 1 {
			t.Fatalf("peer could not advance the plan: %+v (%v)", applied, err)
		}
	})

	// when
	body := postPlanControl(t, faulted, "/openspec/stages", stageInput, http.StatusOK, "")

	// then
	var recovered PlanStage
	if err := json.Unmarshal([]byte(body), &recovered); err != nil || recovered != original {
		t.Fatalf("recovery returned a different stage: %+v (%v)", recovered, err)
	}
	var count int
	if err := peer.db.QueryRowContext(ctx, `SELECT count(*) FROM bundle_stages WHERE project=? AND change_key=?`, bundle.Project, bundle.Change).Scan(&count); err != nil || count != 1 {
		t.Fatalf("recovery created a new stage: %d (%v)", count, err)
	}
	assertPlanControlEventCount(t, peer, owner, bundle.Project, "plan_stage_started", 1)
	stageInput.Bundle.Goal = "Different goal"
	postPlanControl(t, peer, "/openspec/stages", stageInput, http.StatusConflict, "CONFLICT")
}

func TestPlanImportReview_ReconcilesLiveReplyWithoutHidingRecurringConflict(t *testing.T) {
	// given
	ctx := t.Context()
	writer, peer, loseCommitReply, owner := openProjectEnrollmentReceiptFixture(t)
	bundle := inlinePreviewFixture(t, writer, owner, "plan-review-commit-recovery")
	scope := PlanImportHistoryInput{Project: bundle.Project, Change: bundle.Change}
	observe := func() PlanImportConflict {
		t.Helper()
		err := peer.reportPlanImportConflict(ctx, owner, scope.Project, scope.Change, "apply", "original",
			fault("VERSION_CONFLICT", "Inspect the current plan."))
		if PublicFault(err).Code != "VERSION_CONFLICT" {
			t.Fatal(err)
		}
		items, err := peer.PlanImportConflicts(ctx, owner, scope)
		if err != nil || len(items) != 1 {
			t.Fatalf("expected one pending conflict: %+v (%v)", items, err)
		}
		return items[0]
	}
	first := observe()
	input := ReviewPlanImportConflictInput{PlanImportHistoryInput: scope, ID: first.ID, RequestID: "review-once"}
	var repeated PlanImportConflict
	faulted := loseCommitReply(func() {
		if pending, err := peer.PlanImportConflicts(ctx, owner, scope); err != nil || len(pending) != 0 {
			t.Fatalf("peer did not observe the review before recurrence: %+v (%v)", pending, err)
		}
		repeated = observe()
	})

	// when
	postPlanControl(t, faulted, "/openspec/import/conflicts/review", input, http.StatusOK, "")

	// then
	pending, err := peer.PlanImportConflicts(ctx, owner, scope)
	if err != nil || len(pending) != 1 || pending[0].ID != first.ID || !pending[0].LastSeen.Equal(repeated.LastSeen) {
		t.Fatalf("recovery hid or changed the recurring conflict: %+v (%v)", pending, err)
	}
	assertPlanControlEventCount(t, peer, owner, bundle.Project, "plan_import_conflict_reviewed", 1)
	input.ID = "different-conflict"
	postPlanControl(t, peer, "/openspec/import/conflicts/review", input, http.StatusConflict, "CONFLICT")
}

func assertPlanControlEventCount(t *testing.T, store *Store, owner Actor, project, kind string, want int) {
	t.Helper()
	page, err := store.Events(t.Context(), owner, project, 0)
	if err != nil {
		t.Fatal(err)
	}
	count := 0
	for _, item := range page.Items {
		if item.Kind == kind {
			count++
		}
	}
	if count != want {
		t.Fatalf("expected %d %s events, got %d", want, kind, count)
	}
}

func TestPlanCommands_ReplayOpenSpecAfterSQLiteSourceFreeze(t *testing.T) {
	ctx := t.Context()
	writer, peer, _, owner := openProjectEnrollmentReceiptFixture(t)
	input := inlinePreviewFixture(t, writer, owner, "frozen-plan-receipts")
	input.RequestID = "frozen-preview"
	tasks, design := input.Files["tasks.md"], input.Files["design.md"]
	proof := func(body string) PlanStageFileProof {
		return PlanStageFileProof{SHA256: hash(body), Size: len(body)}
	}
	stageInput := PlanStageInput{Bundle: PlanBundleInput{Project: input.Project, Change: "pending-stage"},
		FileProofs: map[string]PlanStageFileProof{"tasks.md": proof(tasks), "design.md": proof(design)}, RequestID: "frozen-stage"}
	stage, err := writer.StartPlanStage(ctx, owner, stageInput)
	if err != nil {
		t.Fatal(err)
	}
	ref := PlanStageRef{Project: input.Project, Change: stageInput.Bundle.Change, StageID: stage.StageID}
	upload := func(path, content string) PutPlanStageFileInput {
		return PutPlanStageFileInput{PlanStageRef: ref, Path: path, ContentBase64: base64.StdEncoding.EncodeToString([]byte(content))}
	}
	file := upload("tasks.md", tasks)
	if _, err := writer.PutPlanStageFile(ctx, owner, file); err != nil {
		t.Fatal(err)
	}
	preview, err := writer.PreviewPlanBundle(ctx, owner, input)
	if err != nil {
		t.Fatal(err)
	}
	apply := ApplyPlanBundleInput{Project: input.Project, Change: input.Change, ImportID: preview.ImportID,
		ManifestSHA256: preview.ManifestSHA256, ExpectedPlanVersion: &preview.ExpectedPlanVersion}
	pub := postPlanControl(t, writer, "/openspec/import/apply", apply, http.StatusOK, preview.ImportID)
	schema := sqlite.NewSchema(peer.db, nil)
	freeze, err := schema.ChangeCutover(ctx, "freeze", "open-spec-receipts", 1)
	if err != nil {
		t.Fatal(err)
	}
	var before int
	if err := peer.db.QueryRowContext(ctx, "SELECT count(*) FROM events").Scan(&before); err != nil {
		t.Fatal(err)
	}
	postPlanControl(t, peer, "/openspec/stages", stageInput, http.StatusOK, stage.StageID)
	postPlanControl(t, peer, "/openspec/stages/files", file, http.StatusOK, hash(tasks))
	postPlanControl(t, peer, "/openspec/import/preview", input, http.StatusOK, preview.ImportID)
	if replay := postPlanControl(t, peer, "/openspec/import/apply", apply, http.StatusOK, preview.ImportID); replay != pub {
		t.Fatal("frozen publication changed its HTTP response")
	}
	postPlanControl(t, peer, "/openspec/stages/files", upload("design.md", design), http.StatusConflict, "STORAGE_FROZEN")
	postPlanControl(t, peer, "/openspec/stages/files", upload("tasks.md", design), http.StatusConflict, "CONFLICT")
	stageInput.RequestID = "new-frozen-stage"
	postPlanControl(t, peer, "/openspec/stages", stageInput, http.StatusConflict, "STORAGE_FROZEN")

	var after int
	current, err := schema.Cutover(ctx)
	if err != nil || current.Phase != freeze.Phase || current.Epoch != freeze.Epoch {
		t.Fatalf("a retry moved the SQLite cutover state: %+v %v", current, err)
	}
	if err := peer.db.QueryRowContext(ctx, "SELECT count(*) FROM events").Scan(&after); err != nil || before != after {
		t.Fatalf("a frozen replay changed the event count: %d → %d (%v)", before, after, err)
	}
}
