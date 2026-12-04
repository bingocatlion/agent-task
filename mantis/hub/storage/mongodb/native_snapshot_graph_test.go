// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"bytes"
	"errors"
	"io"
	"path/filepath"
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/codeindex"
	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/graphblob"
)

func TestMongoSnapshotArchivesPublishedGraphUnderSharedLock(t *testing.T) {
	plans, err := readCatalogs()
	if err != nil {
		t.Fatal(err)
	}
	replies, ledger := catalogSnapshotAuditFixture(plans)
	_, repo := repositoryBranchFixture()
	blobs := graphblob.Local{Directory: filepath.Join(t.TempDir(), "graphs")}
	provisioned := &Store{contentKeys: graphFixtureKeyring(t), graphBlobs: blobs}
	commit := strings.Repeat("a", 40)
	profile := codeindex.Profile{IndexerVersion: "codegraph-v1", IndexConfigSHA256: strings.Repeat("b", 64)}
	id := graphSnapshotKey(repo.ID, commit, profile)
	body := []byte("test graph object, only encrypted bytes may be exported")
	digest := bytesDigest(body)
	obj, err := provisioned.putGraphBlob(t.Context(), id, storage.RuntimeGraphArtifact{Body: body, Digest: digest})
	if err != nil {
		t.Fatal(err)
	}
	row := graphSnapshotDocument{ID: id, Value: storage.GraphSnapshot{ID: id.Snapshot, Commit: commit,
		Profile: profile, ContentSHA256: digest, ContentBytes: int64(len(body)), CreatedAt: claimTime}, Object: obj}
	replies = append(replies, snapshotLedgerReplyForTest(ledger...))
	for _, name := range catalogSnapshotCollections(plans) {
		if name == graphSnapshotCollection {
			replies = append(replies, findTasksReply(name, row))
		} else {
			replies = append(replies, findTasksReply(name))
		}
	}
	replies = append(replies, findTasksReply(graphSnapshotCollection, row))
	store, seen := mockTaskStore(t, replies...)
	store.contentKeys, store.graphBlobs = provisioned.contentKeys, blobs
	var archive bytes.Buffer
	captured := 0

	status, err := store.DumpCatalogSnapshotWithGraphs(t.Context(), &archive, func(member storage.SnapshotFile, reader io.Reader) error {
		captured++
		if member.Path != "graphs/"+graphBlobDirectory(repo.ID)+"/"+obj.Digest+".json" ||
			member.SHA256 != obj.Digest || member.Size != obj.Size {
			t.Fatal("graph name or fingerprint did not follow the immutable reference")
		}
		if guard, err := store.lockGraphProject(t.Context(), repo.ID.Scope, true); err == nil {
			_ = guard.Close()
			t.Fatal("graph archive released its shared lock before the object was copied")
		}
		sealed, err := io.ReadAll(reader)
		if err != nil || bytes.Contains(sealed, body) || bytesDigest(sealed) != obj.Digest {
			t.Fatal("graph archive did not preserve only the referenced ciphertext")
		}
		return nil
	})

	if err != nil || status.Version != len(plans) || captured != 1 || len(*seen) != len(replies) {
		t.Fatalf("graph backup did not complete: %+v (%v), count %d", status, err, captured)
	}
	cmd := (*seen)[len(*seen)-1].Command
	tick, inc, ok := cmd.Lookup("readConcern", "atClusterTime").TimestampOK()
	if cmd.Lookup("find").StringValue() != graphSnapshotCollection || !ok || (bson.Timestamp{T: tick, I: inc}) != (bson.Timestamp{T: 123, I: 17}) {
		t.Fatal("graph file capture did not use the BSON backup's snapshot coordinates")
	}
	t.Run("inconsistent graph metadata", func(t *testing.T) {
		invalid := row
		invalid.Object.Size = invalid.Value.ContentBytes
		err := store.captureSnapshotGraph(t.Context(), invalid, unexpectedMongoSnapshotGraph)
		if err == nil || err.Error() == "unexpected graph capture" {
			t.Fatalf("invalid graph metadata reached the archive: %v", err)
		}
	})
	t.Run("missing graph storage", func(t *testing.T) {
		absent := &Store{}
		assertClaimFault(t, absent.captureSnapshotGraph(t.Context(), row, unexpectedMongoSnapshotGraph), "VALIDATION")
	})
	t.Run("exclusive maintenance lock", func(t *testing.T) {
		lock, err := store.lockGraphProject(t.Context(), row.ID.Repository.Scope, true)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = lock.Close() }()
		assertClaimFault(t, store.captureSnapshotGraph(t.Context(), row, unexpectedMongoSnapshotGraph), "CONFLICT")
	})
	t.Run("missing encrypted object", func(t *testing.T) {
		absent := row
		absent.Object.Digest = strings.Repeat("f", 64)
		err := store.captureSnapshotGraph(t.Context(), absent, unexpectedMongoSnapshotGraph)
		if err == nil || err.Error() == "unexpected graph capture" {
			t.Fatalf("missing object reached the archive: %v", err)
		}
	})
	t.Run("envelope bound to a different commit", func(t *testing.T) {
		invalid := row
		other := graphSnapshotKey(repo.ID, strings.Repeat("d", 40), profile)
		mismatched, err := provisioned.putGraphBlob(t.Context(), other, storage.RuntimeGraphArtifact{Body: body, Digest: digest})
		if err != nil {
			t.Fatal(err)
		}
		invalid.Object = mismatched
		err = store.captureSnapshotGraph(t.Context(), invalid, unexpectedMongoSnapshotGraph)
		if err == nil || err.Error() == "unexpected graph capture" {
			t.Fatalf("mismatched authenticated coordinates reached the archive: %v", err)
		}
	})
}

func unexpectedMongoSnapshotGraph(storage.SnapshotFile, io.Reader) error {
	return errors.New("unexpected graph capture")
}
