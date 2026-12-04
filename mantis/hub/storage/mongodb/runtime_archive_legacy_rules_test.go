// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"bytes"
	"strings"
	"testing"
	"time"
)

func TestMongoArchiveRejectsLegacyRuleBindingToMissingRevision(t *testing.T) {
	tenant, fixture := runtimeArchiveFixture()
	stamp := time.Unix(1700000010, 0).UTC()
	id := legacyRuleID{Tenant: tenant, Slug: "checks"}
	fixture[legacyRuleHeadCollection] = []any{legacyRuleHead{ID: id, Version: 1, Created: stamp}}
	fixture[legacyRuleVersionCollection] = []any{legacyRuleDocument{
		ID: legacyRuleVersionID{Rule: id, Version: 1}, Body: "Run the integration checks.", Author: archiveOwner, Created: stamp,
	}}
	missing := 2
	fixture[legacyRuleBindingCollection] = []any{legacyRuleBinding{
		ID: legacyRuleBindingID{Scope: projectID{Tenant: tenant, Project: "build"}, Slug: id.Slug}, Version: &missing,
	}}
	data := encodeRuntimeArchive(t, fixture)
	_, _, _, err := ProjectCatalogRuntime(t.Context(), bytes.NewReader(data), int64(len(data)), tenant)
	if err == nil || !strings.Contains(err.Error(), "legacy rule binding references a missing revision") {
		t.Fatalf("archive should reject a dangling legacy rule binding, got %v", err)
	}
}
