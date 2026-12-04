// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/hub/storage"
)

func TestMongoArchiveRejectsMissingOrdinaryMemoryRevision(t *testing.T) {
	tenant, fixture := runtimeArchiveFixture()
	p := projectID{Tenant: tenant, Project: "build"}
	id := memoryID{Project: p, Scope: "project", Key: "test/gap"}
	stamp := time.Unix(1700000010, 0).UTC()
	revision := memoryRevisionID{Memory: id, Version: 2}
	keyring := graphFixtureKeyring(t)
	binding, err := memoryContentBinding(revision, "owner", stamp)
	if err != nil {
		t.Fatal(err)
	}
	body := []byte("A validated second revision")
	envelope, err := keyring.Seal(planContentNamespace(p), p.Project, binding, body)
	if err != nil {
		t.Fatal(err)
	}
	tag, err := keyring.VerificationTag(keyring.ActiveID(), planContentNamespace(p)+"\x00"+p.Project)
	if err != nil {
		t.Fatal(err)
	}
	fixture[planContentKeyCollection] = []any{contentKeyDocument{ID: contentKeyID{Project: p, KeyID: keyring.ActiveID()}, Tag: tag}}
	fixture[memoryHeadCollection] = []any{memoryHead{ID: id, Version: 2, Author: "owner", Updated: stamp}}
	fixture[memoryRevisionCollection] = []any{memoryRevision{ID: revision, Author: "owner", Created: stamp, Size: len(body), Content: envelope}}
	data := encodeRuntimeArchive(t, fixture)
	_, _, _, err = ProjectCatalogRuntime(t.Context(), bytes.NewReader(data), int64(len(data)), tenant)
	if err == nil || !strings.Contains(err.Error(), "memory history has missing revisions") {
		t.Fatalf("an archive with missing memory history should be rejected, got %v", err)
	}
}

func TestMongoArchiveRejectsFilePinWithoutRetainedRevision(t *testing.T) {
	tenant, fixture := runtimeArchiveFixture()
	p := projectID{Tenant: tenant, Project: "build"}
	ref := memoryRevisionID{Memory: memoryID{Project: p, Scope: "file", Key: "team/AGENTS.md"}, Version: 1}
	fixture[memoryFilePinCollection] = []any{bson.M{"_id": ref, "pinned_by": "owner", "pinned_at": time.Unix(1700000010, 0).UTC()}}
	data := encodeRuntimeArchive(t, fixture)
	_, _, _, err := ProjectCatalogRuntime(t.Context(), bytes.NewReader(data), int64(len(data)), tenant)
	if err == nil || !strings.Contains(err.Error(), "file pin has no retained revision") {
		t.Fatalf("an archive with a pin to a missing file revision should be rejected, got %v", err)
	}
}

func TestMongoArchivePreservesFileConflictWithPrunedBase(t *testing.T) {
	tenant, fixture := runtimeArchiveFixture()
	p := projectID{Tenant: tenant, Project: "build"}
	file := storage.MemoryFileRef{Project: p.Project, Machine: "team", LogicalPath: "AGENTS.md"}
	stamp := time.Unix(1700000010, 0).UTC()
	keyring := graphFixtureKeyring(t)
	digestBody := []byte("Offline candidate with a retired base")
	digest := bytesDigest(digestBody)
	conflictID := storage.FileMemoryConflictID(file, 1, 3, digest)
	candidate := memoryFileCandidate{Machine: file.Machine, Path: file.LogicalPath, Base: 1, Observed: 3,
		Digest: digest, CreatedBy: "owner", CreatedAt: stamp}
	binding, err := memoryFileCandidateBinding(conflictID, candidate)
	if err != nil {
		t.Fatal(err)
	}
	candidate.Incoming, err = keyring.Seal(planContentNamespace(p), p.Project, binding, digestBody)
	if err != nil {
		t.Fatal(err)
	}
	current := memoryRevisionID{Memory: memoryKey(p, file.Address()), Version: 3}
	binding, err = memoryContentBinding(current, "owner", stamp)
	if err != nil {
		t.Fatal(err)
	}
	currentBody := []byte("Retained third version")
	envelope, err := keyring.Seal(planContentNamespace(p), p.Project, binding, currentBody)
	if err != nil {
		t.Fatal(err)
	}
	tag, err := keyring.VerificationTag(keyring.ActiveID(), planContentNamespace(p)+"\x00"+p.Project)
	if err != nil {
		t.Fatal(err)
	}
	fixture[planContentKeyCollection] = []any{contentKeyDocument{ID: contentKeyID{Project: p, KeyID: keyring.ActiveID()}, Tag: tag}}
	fixture[memoryHeadCollection] = []any{memoryHead{ID: current.Memory, Version: 3, Author: "owner", Updated: stamp}}
	fixture[memoryRevisionCollection] = []any{memoryRevision{ID: current, Author: "owner", Created: stamp, Size: len(currentBody), Content: envelope}}
	fixture[memoryFileConflictCollection] = []any{memoryFileConflict{ID: memoryFileConflictID{Project: p, Reference: conflictID}, Candidate: candidate}}
	data := encodeRuntimeArchive(t, fixture)
	archive, _, _, err := ProjectCatalogRuntime(t.Context(), bytes.NewReader(data), int64(len(data)), tenant)
	if err != nil {
		t.Fatal(err)
	}
	projection := archive.CutoverProjection(stamp, keyring)
	if projection.Knowledge.MemoryVersions != 1 || projection.Knowledge.FileConflicts != 1 ||
		len(projection.MemoryTables) != 2 || projection.MemoryTables[1].Name != "memory_file_conflicts" {
		t.Fatal("the pruned base must not be recreated as a revision")
	}
	rows, err := projection.MemoryTables[1].Open(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := rows.Close(); err != nil {
			t.Error(err)
		}
	})
	if !rows.Next() {
		t.Fatal("the file conflict row was not projected")
	}
	values, err := rows.Values()
	if err != nil {
		t.Fatal(err)
	}
	body := values[8].([]byte)
	defer clear(body)
	if values[5] != 1 || values[6] != nil || values[7] != 3 || !bytes.Equal(body, digestBody) {
		t.Fatal("expected the original base number, a null base reference, the observed revision and the original candidate")
	}
}
