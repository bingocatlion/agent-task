// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"bytes"
	"strings"
	"testing"

	"mantis.local/mantis/hub/storage"
)

func TestMongoArchiveRejectsNegativeKnowledgeRetentionReceipt(t *testing.T) {
	tenant, fixture := runtimeArchiveFixture()
	project := projectID{Tenant: tenant, Project: "build"}
	key := projectCommandReceiptID(project, storage.KnowledgeRetentionReceiptKey(project.Project, "prune"))
	fixture[receiptCollection] = append(fixture[receiptCollection], taskResultReceipt{
		ID: key, Fingerprint: strings.Repeat("f", 64), Count: 1,
		Body: []byte(`{"FileVersions":-1,"GraphObjects":0}`),
	})
	data := encodeRuntimeArchive(t, fixture)
	_, _, _, err := ProjectCatalogRuntime(t.Context(), bytes.NewReader(data), int64(len(data)), tenant)
	if err == nil || !strings.Contains(err.Error(), "knowledge retention receipt") {
		t.Fatalf("archive should reject an impossible completed knowledge retention result, got %v", err)
	}
}
