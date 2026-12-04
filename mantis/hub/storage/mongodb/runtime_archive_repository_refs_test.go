// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

func TestMongoArchiveRejectsDefaultBranchOutsideInventory(t *testing.T) {
	tenant, fixture := runtimeArchiveFixture()
	repo := repositoryID{Scope: projectID{Tenant: tenant, Project: "build"}, Repo: "repo"}
	fixture[repositoryBranchCollection] = []any{repositoryBranchInventory{
		ID: repo, Version: 1, DefaultBranch: "missing", ObservedAt: time.Unix(1700000010, 0).UTC(),
		Branches: []storage.RepositoryBranch{{Name: "main", Commit: strings.Repeat("a", 40)}},
	}}
	data := encodeRuntimeArchive(t, fixture)
	_, _, _, err := ProjectCatalogRuntime(t.Context(), bytes.NewReader(data), int64(len(data)), tenant)
	if err == nil || !strings.Contains(err.Error(), "branch inventory") {
		t.Fatalf("archive should reject an absent default branch, got %v", err)
	}
}
