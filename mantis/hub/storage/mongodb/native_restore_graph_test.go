// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"bytes"
	"io"
	"path/filepath"
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/codeindex"
	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/graphblob"
)

func TestMongoRestoreValidatesHistoricalKeysAndInstallsOnlyVerifiedGraphCiphertext(t *testing.T) {
	ctx := t.Context()
	keys := graphFixtureKeyring(t)
	_, repo := repositoryBranchFixture()
	profile := codeindex.Profile{IndexerVersion: "codegraph-v1", IndexConfigSHA256: strings.Repeat("b", 64)}
	commit := strings.Repeat("a", 40)
	id := graphSnapshotKey(repo.ID, commit, profile)
	body := []byte("fixture historical graph")
	source := &Store{contentKeys: keys, graphBlobs: graphblob.Local{Directory: filepath.Join(t.TempDir(), "source")}}
	digest := bytesDigest(body)
	object, err := source.putGraphBlob(ctx, id, storage.RuntimeGraphArtifact{Body: body, Digest: digest})
	if err != nil {
		t.Fatal(err)
	}
	row := graphSnapshotDocument{ID: id, Value: storage.GraphSnapshot{ID: id.Snapshot, Commit: commit, Profile: profile,
		ContentSHA256: digest, ContentBytes: int64(len(body)), CreatedAt: claimTime}, Object: object}
	graph := mongoRestoreBSONFixture(t, row)
	marks := make(map[string][]byte)
	for _, version := range []struct {
		name      string
		namespace string
	}{
		{graphKeyCollection, graphContentNamespace(repo.ID.Scope)},
		{planContentKeyCollection, planContentNamespace(repo.ID.Scope)},
	} {
		tag, err := keys.VerificationTag(keys.ActiveID(), version.namespace+"\x00"+repo.ID.Scope.Project)
		if err != nil {
			t.Fatal(err)
		}
		marks[version.name+".bson"] = mongoRestoreBSONFixture(t, contentKeyDocument{
			ID: contentKeyID{Project: repo.ID.Scope, KeyID: keys.ActiveID()}, Tag: tag,
		})
	}
	marks[graphSnapshotCollection+".bson"] = graph
	archive := fixtureCatalogSnapshot(t, marks)
	reader, size := bytes.NewReader(archive), int64(len(archive))
	open := func(storage.SnapshotFile) (io.ReadCloser, error) {
		return source.graphBlobs.Open(ctx, graphBlobDirectory(repo.ID), object.Digest)
	}
	if err := CheckCatalogRestoreContent(ctx, reader, size, keys, open); err != nil {
		t.Fatal(err)
	}
	if err := CheckCatalogRestoreContent(ctx, reader, size, nil, open); err == nil {
		t.Fatal("required content-key identities were ignored")
	}
	if err := CheckCatalogRestoreContent(ctx, bytes.NewReader([]byte("invalid ZIP")), 11, keys, open); err == nil {
		t.Fatal("a malformed ZIP file reached the content key check")
	}
	if err := CheckCatalogRestoreContent(ctx, reader, size, keys, func(storage.SnapshotFile) (io.ReadCloser, error) {
		return nil, io.ErrClosedPipe
	}); err == nil {
		t.Fatal("a missing graph source was ignored")
	}
	untagged := fixtureCatalogSnapshot(t, map[string][]byte{graphSnapshotCollection + ".bson": graph})
	if err := CheckCatalogRestoreContent(ctx, bytes.NewReader(untagged), int64(len(untagged)), nil, open); err == nil {
		t.Fatal("a graph envelope was accepted without a content key")
	}
	if err := CheckCatalogRestoreContent(ctx, reader, size, keys, func(storage.SnapshotFile) (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader([]byte("wrong artifact"))), nil
	}); err == nil {
		t.Fatal("a mismatched graph file was accepted")
	}
	target := &Store{contentKeys: keys, graphBlobs: graphblob.Local{Directory: filepath.Join(t.TempDir(), "target")}}
	unconfigured := &Store{}
	if err := unconfigured.CheckRestoredCatalogGraphs(ctx, reader, size); err == nil {
		t.Fatal("a target without graph storage passed verification")
	}
	if err := unconfigured.RestoreCatalogGraphObjects(ctx, reader, size, open); err == nil {
		t.Fatal("a target without graph storage accepted archived ciphertext")
	}
	if err := target.RestoreCatalogGraphObjects(ctx, bytes.NewReader([]byte("invalid ZIP")), 11, open); err == nil {
		t.Fatal("a malformed ZIP reached the target graph volume")
	}
	if err := target.CheckRestoredCatalogGraphs(ctx, reader, size); err == nil {
		t.Fatal("an empty graph volume passed verification")
	}
	if err := target.RestoreCatalogGraphObjects(ctx, reader, size, open); err != nil {
		t.Fatal(err)
	}
	if err := target.CheckRestoredCatalogGraphs(ctx, reader, size); err != nil {
		t.Fatal(err)
	}
	if err := target.RestoreCatalogGraphObjects(ctx, reader, size, func(storage.SnapshotFile) (io.ReadCloser, error) {
		return nil, io.ErrClosedPipe
	}); err != nil {
		t.Fatalf("an already verified immutable graph should be reused: %v", err)
	}
	if err := target.graphBlobs.Put(ctx, graphBlobDirectory(repo.ID), object.Digest, []byte("different preexisting data")); err != nil {
		t.Fatal(err)
	}
	if err := target.RestoreCatalogGraphObjects(ctx, reader, size, open); err == nil {
		t.Fatal("invalid preexisting content was silently overwritten")
	}
}

func TestMongoRestoreRejectsMalformedGraphCatalogRows(t *testing.T) {
	keys := graphFixtureKeyring(t)
	for _, tc := range []struct {
		name  string
		entry string
		row   any
	}{
		{name: "key ID is not an object", entry: graphKeyCollection + ".bson", row: bson.M{"_id": "key"}},
		{name: "graph ID is not an object", entry: graphSnapshotCollection + ".bson", row: bson.M{"_id": "graph"}},
		{name: "missing graph digest and timestamp", entry: graphSnapshotCollection + ".bson", row: bson.M{"_id": bson.M{}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data := fixtureCatalogSnapshot(t, map[string][]byte{tc.entry: mongoRestoreBSONFixture(t, tc.row)})
			if err := CheckCatalogRestoreContent(t.Context(), bytes.NewReader(data), int64(len(data)), keys,
				func(storage.SnapshotFile) (io.ReadCloser, error) {
					t.Fatal("malformed archive caused graph file access")
					return nil, io.ErrClosedPipe
				}); err == nil {
				t.Fatal("malformed graph metadata was accepted")
			}
		})
	}
	empty := fixtureCatalogSnapshot(t, map[string][]byte{ledgerCollection + ".bson": nil})
	if err := CheckCatalogRestoreContent(t.Context(), bytes.NewReader(empty), int64(len(empty)), keys, nil); err != nil {
		t.Fatalf("archive before graph migrations should not require graph object access: %v", err)
	}
}

func mongoRestoreBSONFixture(t *testing.T, value any) []byte {
	t.Helper()
	raw, err := bson.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}
