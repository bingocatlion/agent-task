// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"bytes"
	"strings"
	"testing"
)

func TestMongoArchiveRejectsGraphTargetWithoutOwningBuild(t *testing.T) {
	tenant, fixture := runtimeArchiveFixture()
	repo := repositoryID{Scope: projectID{Tenant: tenant, Project: "build"}, Repo: "repo"}
	fixture[graphTargetCollection] = []any{graphTarget{
		ID: graphTargetID{Repository: repo, Branch: "main"}, Desired: "graphjob_missing",
	}}
	data := encodeRuntimeArchive(t, fixture)

	_, _, _, err := ProjectCatalogRuntime(t.Context(), bytes.NewReader(data), int64(len(data)), tenant)

	if err == nil || !strings.Contains(err.Error(), "graph target has invalid branch or desired build") {
		t.Fatalf("a branch graph pointer without its build must stop preflight, got %v", err)
	}
}
