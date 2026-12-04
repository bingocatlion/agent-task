// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

func TestMongoArchiveRejectsPreviewWithMissingViewPart(t *testing.T) {
	tenant, fixture := runtimeArchiveFixture()
	digest := strings.Repeat("a", 64)
	plan := planID{Scope: projectID{Tenant: tenant, Project: "build"}, Change: "delivery"}
	fixture[planPreviewCollection] = []any{planPreviewDocument{
		ID:              planResourceID{Plan: plan, Reference: planPreviewReference(2, digest)},
		ExpectedVersion: 2, Digest: digest, ViewSize: 10, ViewDigest: digest,
		Created: time.Unix(1700000010, 0).UTC(),
	}}
	data := encodeRuntimeArchive(t, fixture)

	_, _, _, err := ProjectCatalogRuntime(t.Context(), bytes.NewReader(data), int64(len(data)), tenant)

	if err == nil || !strings.Contains(err.Error(), "missing preview parts") {
		t.Fatalf("an incomplete encrypted preview must stop preflight, got %v", err)
	}
}

func TestMongoArchiveAcceptsCompletedStageWithEmptyFileMap(t *testing.T) {
	keyring := graphFixtureKeyring(t)
	source := Store{contentKeys: keyring}
	plan := planID{Scope: projectID{Tenant: "source", Project: "build"}, Change: "delivery"}
	header := storage.PlanStageInput{Bundle: storage.PlanBundleInput{Project: "build", Change: "delivery", Files: map[string]string{}},
		FileProofs: map[string]storage.PlanStageFileProof{"tasks.md": {SHA256: strings.Repeat("a", 64), Size: 12}}}
	stageManifest, err := json.Marshal(header)
	if err != nil {
		t.Fatal(err)
	}
	id := planResourceID{Plan: plan, Reference: "stage_" + digestCredential("0\n"+string(stageManifest))}
	preview := planResourceID{Plan: plan, Reference: planPreviewReference(0, strings.Repeat("b", 64))}
	header.Bundle.Files = nil
	previewManifest, err := json.Marshal(header)
	if err != nil {
		t.Fatal(err)
	}
	sealed, err := source.sealPlanBytes(preview, "preview-manifest", "", previewManifest)
	if err != nil {
		t.Fatal(err)
	}
	drafts := newMongoPlanArchive()
	drafts.previews[preview] = planPreviewDocument{ID: preview, Manifest: sealed}

	if err := drafts.verifyStageManifest(&source, planStageDocument{ID: id, PreviewID: preview.Reference}, stageManifest, nil); err != nil {
		t.Fatalf("an empty file map must preserve its original stage ID and match the preview manifest: %v", err)
	}
}

func TestMongoArchivePreservesUploadedFileBeforePreviewValidation(t *testing.T) {
	source := Store{contentKeys: graphFixtureKeyring(t)}
	id := planResourceID{Plan: planID{Scope: projectID{Tenant: "source", Project: "build"}, Change: "delivery"},
		Reference: "stage_fixture"}
	body := []byte("Unreviewed upload with an embedded\x00byte")
	part, err := source.newPlanFilePart(id, planPartStageFile, "tasks.md", body)
	if err != nil {
		t.Fatal(err)
	}

	files, err := archivePlanFiles(&source, id, []planBundlePart{part},
		map[string]storage.PlanStageFileProof{"tasks.md": {SHA256: bytesDigest(body), Size: len(body)}})

	if err != nil || files["tasks.md"] != string(body) {
		t.Fatalf("a partial upload with its declared bytes must migrate before preview validation: %v", err)
	}
}
