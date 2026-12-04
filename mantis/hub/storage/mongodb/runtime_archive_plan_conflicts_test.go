// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestMongoArchiveRejectsPlanConflictWithPartialReviewProvenance(t *testing.T) {
	tenant, fixture := runtimeArchiveFixture()
	project := projectID{Tenant: tenant, Project: "build"}
	keyring := graphFixtureKeyring(t)
	source := Store{contentKeys: keyring}
	id := planResourceID{Plan: planID{Scope: project, Change: "delivery"}, Reference: "import_conflict_fixture"}
	stamp := time.Unix(1700000010, 0).UTC()
	content, err := source.sealPlanBytes(id, planConflictContent, conflictContentBinding("apply", "preview_fixture", "CONFLICT"),
		[]byte("Original diagnostic"))
	if err != nil {
		t.Fatal(err)
	}
	tag, err := keyring.VerificationTag(keyring.ActiveID(), planContentNamespace(project)+"\x00"+project.Project)
	if err != nil {
		t.Fatal(err)
	}
	fixture[planContentKeyCollection] = []any{contentKeyDocument{ID: contentKeyID{Project: project, KeyID: keyring.ActiveID()}, Tag: tag}}
	fixture[planConflictCollection] = []any{bson.M{
		"_id": id, "phase": "apply", "source_id": "preview_fixture", "code": "CONFLICT",
		"content": content, "last_seen": stamp, "reviewed_at": stamp,
	}}
	data := encodeRuntimeArchive(t, fixture)

	_, _, _, err = ProjectCatalogRuntime(t.Context(), bytes.NewReader(data), int64(len(data)), tenant)

	if err == nil || !strings.Contains(err.Error(), "invalid review provenance") {
		t.Fatalf("a conflict with a review time and no reviewer must stop preflight, got %v", err)
	}
}
