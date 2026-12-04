// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

func TestMongoArchiveRejectsIncompletePublishedRuleManifest(t *testing.T) {
	tenant, fixture := runtimeArchiveFixture()
	stamp := time.Unix(1700000010, 0).UTC()
	set := ruleSetID{Tenant: tenant, Slug: "delivery"}
	fixture[ruleSetCollection] = []any{ruleSetDocument{
		ID: set, Name: "Delivery rules", Author: archiveOwner, CreatedAt: stamp, Defaults: "{}", LatestRelease: 1,
	}}
	fixture[ruleReleaseCollection] = []any{ruleReleaseDocument{
		ID: ruleReleaseID{Set: set, Release: 1}, Request: "release-one", Fingerprint: strings.Repeat("a", 64),
		Defaults: "{}", FileCount: 1,
		Value: storage.RuleSetRelease{RuleSet: set.Slug, Release: 1, Author: archiveOwner, CreatedAt: stamp},
	}}
	data := encodeRuntimeArchive(t, fixture)
	_, _, _, err := ProjectCatalogRuntime(t.Context(), bytes.NewReader(data), int64(len(data)), tenant)
	if err == nil || !strings.Contains(err.Error(), "rule release manifest is incomplete") {
		t.Fatalf("archive should reject an incomplete published rule manifest, got %v", err)
	}
}
