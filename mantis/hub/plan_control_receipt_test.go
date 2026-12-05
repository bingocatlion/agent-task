// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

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
	input := struct {
		PlanStageInput
		Request string `json:"request_id"`
	}{stageInput, "original-stage"}
	_, cancel := context.WithCancel(ctx)
	defer cancel()
	postPlanControl(t, fail(cancel), "/openspec/stages", input, 503, "COMMIT_UNKNOWN")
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
		err := writer.reportPlanImportConflict(ctx, project, change, "apply", "example-preview", fault("VERSION_CONFLICT", "Inspect the updated plan."))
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
	input := struct {
		ReviewPlanImportConflictInput
		Request string `json:"request_id"`
	}{ReviewPlanImportConflictInput{PlanImportHistoryInput: scope, ID: first.ID}, "original-review"}
	const route = "/openspec/import/conflicts/review"
	_, cancel := context.WithCancel(ctx)
	defer cancel()
	postPlanControl(t, fail(cancel), route, input, 503, "COMMIT_UNKNOWN")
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
	handler, err := NewHandler(store, ownerCommandReceiptFixtureKey)
	if err != nil {
		t.Fatal(err)
	}
	body, err := json.Marshal(input)
	if err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, APIPrefix+path, strings.NewReader(string(body)))
	request.Header.Set("Authorization", "Bearer "+ownerCommandReceiptFixtureKey)
	request.Header.Set("Content-Type", "application/json")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	result := response.Body.String()
	if response.Code != expectedStatus || (expected != "" && !strings.Contains(result, expected)) {
		t.Fatalf("expected HTTP %d %s, got %d %s", expectedStatus, expected, response.Code, result)
	}
	return result
}
