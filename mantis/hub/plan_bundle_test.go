package hub_test

import (
	"crypto/sha256"
	"encoding/base64"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"mantis.local/mantis/hub"
)

func TestPlanStage_OnlyMakesACompleteVerifiedManifestPreviewable(t *testing.T) {
	f := newDispatchFixture(t)
	const content = "- [ ] 1.1 Prove exact source\r\n"
	in := hub.PlanStageInput{
		Bundle: hub.PlanBundleInput{Project: "demo", Change: "staged"},
		FileProofs: map[string]hub.PlanStageFileProof{
			"tasks.md": {SHA256: fmt.Sprintf("%x", sha256.Sum256([]byte(content))), Size: len(content)},
		},
	}
	var first, replay hub.PlanStage
	f.request(t, "POST", "/openspec/stages", dispatchOwner, in, http.StatusOK, &first)
	f.request(t, "POST", "/openspec/stages", dispatchOwner, in, http.StatusOK, &replay)
	if first.StageID != replay.StageID || first.StageID == "" {
		t.Fatal("an interrupted caller could not find the prior stage")
	}
	ref := hub.PlanStageRef{Project: "demo", Change: "staged", StageID: first.StageID}
	f.request(t, "POST", "/openspec/stages/preview", dispatchOwner, ref, http.StatusConflict, nil)
	file := hub.PutPlanStageFileInput{PlanStageRef: ref, Path: "tasks.md", ContentBase64: base64.StdEncoding.EncodeToString([]byte("wrong body"))}
	f.request(t, "POST", "/openspec/stages/files", dispatchOwner, file, http.StatusConflict, nil)
	file.ContentBase64 = base64.StdEncoding.EncodeToString([]byte(content))
	f.request(t, "POST", "/openspec/stages/files", f.token, file, http.StatusForbidden, nil)
	f.request(t, "POST", "/openspec/stages/files", dispatchOwner, file, http.StatusOK, nil)
	var draft, readback hub.PlanImportPreview
	f.request(t, "POST", "/openspec/stages/preview", dispatchOwner, ref, http.StatusOK, &draft)
	f.request(t, "POST", "/openspec/stages/files", dispatchOwner, file, http.StatusOK, nil)
	f.request(t, "POST", "/openspec/stages/preview", dispatchOwner, ref, http.StatusOK, &readback)
	if draft.ImportID != readback.ImportID || len(draft.Files) != 1 || draft.Files[0].SHA256 != in.FileProofs["tasks.md"].SHA256 {
		t.Fatalf("staged bytes or retry result changed: %+v, %+v", draft, readback)
	}
	f.request(t, "GET", "/projects/demo/changes/staged/pending", dispatchOwner, nil, http.StatusOK, nil)
}

// TestPlanBundle_PreviewApplyReplaysAndRejectsStaleVersion tests the public
// two-phase contract, atomic document visibility and identity preservation.
func TestPlanBundle_PreviewApplyReplaysAndRejectsStaleVersion(t *testing.T) {
	f := newDispatchFixture(t)
	files := map[string]string{
		"tasks.md":              "# Checklist\r\n- [ ] 1.1 Verified\r\n",
		"proposal.md":           "# Proposal\r\n",
		"design.md":             "# Design\n",
		"specs/example/spec.md": "## Requirement\n",
	}
	var first, stale struct {
		ID          string `json:"import_id"`
		Fingerprint string `json:"manifest_sha256"`
		Version     int64  `json:"expected_plan_version"`
	}
	in := map[string]any{"project": "demo", "change": "bundle", "files": files}
	f.request(t, http.MethodPost, "/openspec/import/preview", dispatchOwner, in, http.StatusOK, &first)
	files["design.md"] = "# Different design\n"
	f.request(t, http.MethodPost, "/openspec/import/preview", dispatchOwner, in, http.StatusOK, &stale)
	if first.ID == "" || first.Fingerprint == "" || first.Version != 0 || stale.Fingerprint == first.Fingerprint {
		t.Fatalf("bad staged imports: %+v and %+v", first, stale)
	}
	var board []hub.Task
	f.request(t, http.MethodGet, "/projects/demo/tasks", dispatchOwner, nil, http.StatusOK, &board)
	if len(board) != 1 {
		t.Fatal("preview exposed uncommitted tasks")
	}
	f.request(t, http.MethodPost, "/openspec/import/apply", dispatchOwner, map[string]any{
		"project": "demo", "change": "bundle", "import_id": first.ID, "manifest_sha256": first.Fingerprint,
	}, http.StatusBadRequest, nil)
	apply := map[string]any{"project": "demo", "change": "bundle", "import_id": first.ID,
		"manifest_sha256": "changed", "expected_plan_version": first.Version}
	f.request(t, http.MethodPost, "/openspec/import/apply", dispatchOwner, apply, http.StatusConflict, nil)
	apply["manifest_sha256"] = first.Fingerprint
	var committed, duplicate struct {
		Tasks       []hub.Task         `json:"tasks"`
		PlanVersion int64              `json:"plan_version"`
		Documents   []hub.DocumentMeta `json:"documents"`
	}
	f.request(t, http.MethodPost, "/openspec/import/apply", dispatchOwner, apply, http.StatusOK, &committed)
	f.request(t, http.MethodPost, "/openspec/import/apply", dispatchOwner, apply, http.StatusOK, &duplicate)
	if committed.PlanVersion != 1 || duplicate.PlanVersion != 1 || len(committed.Tasks) != 1 || len(duplicate.Tasks) != 1 ||
		duplicate.Tasks[0].ID != committed.Tasks[0].ID || len(committed.Documents) != 4 {
		t.Fatalf("wrong committed manifest or replay: %+v and %+v", committed, duplicate)
	}
	var documents []hub.DocumentMeta
	f.request(t, http.MethodPost, "/documents/list", dispatchOwner, hub.DocumentScope{Project: "demo", Change: "bundle"}, http.StatusOK, &documents)
	if len(documents) != 4 {
		t.Fatal("applied documents did not publish with the plan")
	}
	var saved hub.Document
	f.request(t, http.MethodPost, "/documents/get", dispatchOwner, hub.DocumentRef{
		DocumentScope: hub.DocumentScope{Project: "demo", Change: "bundle"}, Name: "proposal.md",
	}, http.StatusOK, &saved)
	if string(saved.Content) != "# Proposal\r\n" {
		t.Fatal("source proposal bytes were not retained")
	}
	apply["import_id"], apply["manifest_sha256"] = stale.ID, stale.Fingerprint
	f.request(t, http.MethodPost, "/openspec/import/apply", dispatchOwner, apply, http.StatusConflict, nil)
	var history []struct {
		ImportID         string `json:"import_id"`
		PublishedVersion int64  `json:"published_version"`
	}
	f.request(t, http.MethodGet, "/projects/demo/changes/bundle/imports", f.token, nil, http.StatusForbidden, nil)
	f.request(t, http.MethodGet, "/projects/demo/changes/bundle/imports", dispatchOwner, nil, http.StatusOK, &history)
	versions := map[string]int64{}
	for _, item := range history {
		versions[item.ImportID] = item.PublishedVersion
	}
	if len(versions) != 2 || versions[first.ID] != 1 || versions[stale.ID] != 0 {
		t.Fatalf("unexpected preview and publication history: %+v", history)
	}
	var conflicts []struct {
		ID string `json:"id"`
	}
	f.request(t, http.MethodGet, "/projects/demo/changes/bundle/import-conflicts", dispatchOwner, nil, http.StatusOK, &conflicts)
	if len(conflicts) != 2 || conflicts[0].ID == "" {
		t.Fatalf("expected explicit conflict records for review: %+v", conflicts)
	}
	f.request(t, http.MethodPost, "/openspec/import/conflicts/review", dispatchOwner, map[string]string{
		"project": "demo", "change": "bundle", "id": conflicts[0].ID,
	}, http.StatusOK, nil)
	f.request(t, http.MethodGet, "/projects/demo/changes/bundle/import-conflicts", dispatchOwner, nil, http.StatusOK, &conflicts)
	if len(conflicts) != 1 {
		t.Fatalf("reviewed conflict remained in the pending queue: %+v", conflicts)
	}
}

func TestPlanBundle_ResolvesExplicitCrossChangeMetadataInsideProject(t *testing.T) {
	f := newDispatchFixture(t)
	var prerequisite []hub.Task
	f.request(t, http.MethodPost, "/openspec/import", dispatchOwner, hub.ImportInput{Project: "demo", Change: "setup",
		Entries: []hub.ImportEntry{{Key: "db", Title: "Set up database", Fingerprint: strings.Repeat("a", 64)}}},
		http.StatusOK, &prerequisite)
	in := hub.PlanBundleInput{Project: "demo", Change: "api", Files: map[string]string{
		"tasks.md":      "- [ ] 1.1 Implement API\n",
		"metadata.json": `{"goal":"Deploy API","dependencies":{"1.1":["setup/db"]}}`,
	}}
	var preview hub.PlanImportPreview
	f.request(t, http.MethodPost, "/openspec/import/preview", dispatchOwner, in, http.StatusOK, &preview)
	apply := hub.ApplyPlanBundleInput{Project: in.Project, Change: in.Change, ImportID: preview.ImportID,
		ManifestSHA256: preview.ManifestSHA256, ExpectedPlanVersion: &preview.ExpectedPlanVersion}
	var applied hub.PlanImportResult
	f.request(t, http.MethodPost, "/openspec/import/apply", dispatchOwner, apply, http.StatusOK, &applied)
	f.request(t, http.MethodPost, "/tasks/claim", f.token, hub.ClaimTaskInput{Project: "demo", TaskID: applied.Tasks[0].ID},
		http.StatusConflict, nil)
	f.request(t, http.MethodPost, "/tasks/claim", f.token, hub.ClaimTaskInput{Project: "demo", TaskID: prerequisite[0].ID},
		http.StatusOK, nil)
	f.request(t, http.MethodPost, "/projects", dispatchOwner, hub.Project{ID: "other"}, http.StatusOK, nil)
	in.Project = "other"
	f.request(t, http.MethodPost, "/openspec/import/preview", dispatchOwner, in, http.StatusBadRequest, nil)
}
