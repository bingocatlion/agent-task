// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"archive/zip"
	"bytes"
	"context"
	"errors"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/hub/storage"
)

// TestMongoBackupAndRestoreRejectPendingRetention keeps an unfinished batch local to its graph directory.
func TestMongoBackupAndRestoreRejectPendingRetention(t *testing.T) {
	plans, err := readCatalogs()
	if err != nil {
		t.Fatal(err)
	}
	p := keyForProject(claimProject)
	pending := taskResultReceipt{
		ID:          projectCommandReceiptID(p, storage.PendingKnowledgeRetentionKey(p.Project)),
		Fingerprint: strings.Repeat("a", 64), Count: 1, Body: []byte(`{"RequestID":"pending"}`),
	}
	replies, ledger := catalogSnapshotAuditFixture(plans)
	replies = append(replies, snapshotLedgerReplyForTest(ledger...))
	for _, name := range catalogSnapshotCollections(plans) {
		if name == receiptCollection {
			replies = append(replies, findTasksReply(name, pending))
			break
		}
		replies = append(replies, findTasksReply(name))
	}
	store, _ := mockTaskStore(t, replies...)
	if _, err := store.DumpCatalogSnapshot(t.Context(), new(bytes.Buffer)); err == nil ||
		!strings.Contains(err.Error(), "pending knowledge retention") {
		t.Fatalf("native backup accepted an unfinished batch: %v", err)
	}

	stamp := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	encoded, err := bson.Marshal(ledgerRecord{Version: 1, SHA256: plans[0].Digest, State: appliedState, PreparedAt: stamp, AppliedAt: &stamp})
	if err != nil {
		t.Fatal(err)
	}
	entries := map[string][]byte{ledgerCollection + ".bson": encoded}
	for _, name := range catalogSnapshotCollections(plans[:1]) {
		entries[name+".bson"] = nil
	}
	entries[receiptCollection+".bson"], err = bson.Marshal(pending)
	if err != nil {
		t.Fatal(err)
	}
	archive := fixtureCatalogSnapshot(t, entries)
	target, commands := mockTaskStore(t)
	if _, err := target.RestoreCatalogSnapshot(t.Context(), bytes.NewReader(archive), int64(len(archive)), nil); err == nil ||
		!strings.Contains(err.Error(), "pending knowledge retention") || len(*commands) != 0 {
		t.Fatalf("native restore accepted an unfinished batch or reached the destination: %v (%d commands)", err, len(*commands))
	}
}

func TestInspectMongoCatalogSnapshotVerifiesExactNamesAndBSON(t *testing.T) {
	plans, err := readCatalogs()
	if err != nil {
		t.Fatal(err)
	}
	stamp := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	first := plans[0]
	ledger := ledgerRecord{Version: 1, SHA256: first.Digest, State: appliedState, PreparedAt: stamp, AppliedAt: &stamp}
	encoded, err := bson.Marshal(ledger)
	if err != nil {
		t.Fatal(err)
	}
	pending := ledger
	pending.State, pending.AppliedAt = preparedState, nil
	prepared, err := bson.Marshal(pending)
	if err != nil {
		t.Fatal(err)
	}
	entries := map[string][]byte{ledgerCollection + ".bson": encoded}
	for _, def := range first.Collections {
		entries[def.Name+".bson"] = nil
	}
	object, err := bson.Marshal(bson.D{{Key: "_id", Value: "example"}, {Key: "version", Value: int64(5)}})
	if err != nil {
		t.Fatal(err)
	}
	taskMember := taskCollection + ".bson"
	entries[taskMember] = object
	for _, tc := range []struct {
		name    string
		modify  func(map[string][]byte)
		invalid bool
	}{
		{name: "older catalog supported", modify: func(map[string][]byte) {}},
		{name: "unknown collection", invalid: true, modify: func(entries map[string][]byte) {
			entries["unexpected.bson"] = entries[taskMember]
		}},
		{name: "missing managed collection", invalid: true, modify: func(entries map[string][]byte) { delete(entries, taskMember) }},
		{name: "substituted managed collection", invalid: true, modify: func(entries map[string][]byte) {
			entries["fake_collection.bson"] = entries[taskMember]
			delete(entries, taskMember)
		}},
		{name: "empty ledger", invalid: true, modify: func(entries map[string][]byte) {
			entries[ledgerCollection+".bson"] = nil
		}},
		{name: "unsealed ledger", invalid: true, modify: func(entries map[string][]byte) {
			entries[ledgerCollection+".bson"] = prepared
		}},
		{name: "wrong BSON length", invalid: true, modify: func(entries map[string][]byte) {
			entries[taskMember] = []byte{1, 0, 0, 0}
		}},
		{name: "truncated BSON", invalid: true, modify: func(entries map[string][]byte) {
			entries[taskMember] = object[:len(object)-1]
		}},
		{name: "invalid BSON terminator", invalid: true, modify: func(entries map[string][]byte) {
			entries[taskMember] = bytes.Clone(object)
			entries[taskMember][len(object)-1] = 1
		}},
		{name: "extra partial frame", invalid: true, modify: func(entries map[string][]byte) {
			entries[taskMember] = append(bytes.Clone(object), 0, 0)
		}},
		{name: "unrecognized ledger checksum", invalid: true, modify: func(entries map[string][]byte) {
			entries[ledgerCollection+".bson"] = bytes.Replace(encoded, []byte(first.Digest), bytes.Repeat([]byte("e"), 64), 1)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			payload := maps.Clone(entries)
			tc.modify(payload)
			archive := fixtureCatalogSnapshot(t, payload)

			status, err := InspectCatalogSnapshot(t.Context(), bytes.NewReader(archive), int64(len(archive)))

			if tc.invalid {
				if err == nil || status.Version != 0 {
					t.Fatalf("invalid archive was accepted: %+v (%v)", status, err)
				}
			} else if err != nil || status.Version != 1 || len(status.History) != 1 || status.History[0].SHA256 != first.Digest {
				t.Fatalf("a supported historical catalog was not recognized: %+v (%v)", status, err)
			}
		})
	}
}

func TestInspectMongoCatalogSnapshotRejectsInvalidContainer(t *testing.T) {
	t.Run("truncated archive", func(t *testing.T) {
		data := fixtureCatalogSnapshot(t, map[string][]byte{ledgerCollection + ".bson": nil})
		data = data[:len(data)-1]
		if _, err := InspectCatalogSnapshot(t.Context(), bytes.NewReader(data), int64(len(data))); err == nil {
			t.Fatal("a truncated ZIP was accepted")
		}
	})
	t.Run("duplicate entry", func(t *testing.T) {
		var data bytes.Buffer
		archive := zip.NewWriter(&data)
		for i := 0; i < 2; i++ {
			if _, err := archive.CreateHeader(&zip.FileHeader{Name: ledgerCollection + ".bson", Method: zip.Store}); err != nil {
				t.Fatal(err)
			}
		}
		if err := archive.Close(); err != nil {
			t.Fatal(err)
		}
		if _, err := InspectCatalogSnapshot(t.Context(), bytes.NewReader(data.Bytes()), int64(data.Len())); err == nil {
			t.Fatal("an ambiguous ledger path was accepted")
		}
	})
	t.Run("cancelled check", func(t *testing.T) {
		data := fixtureCatalogSnapshot(t, map[string][]byte{ledgerCollection + ".bson": nil})
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if _, err := InspectCatalogSnapshot(ctx, bytes.NewReader(data), int64(len(data))); !errors.Is(err, context.Canceled) {
			t.Fatalf("verification should honor cancellation: %v", err)
		}
	})
}

func fixtureCatalogSnapshot(t *testing.T, entries map[string][]byte) []byte {
	t.Helper()
	var dst bytes.Buffer
	zipper := zip.NewWriter(&dst)
	for _, name := range slices.Sorted(maps.Keys(entries)) {
		member, err := zipper.CreateHeader(&zip.FileHeader{Name: name, Method: zip.Store})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := member.Write(entries[name]); err != nil {
			t.Fatal(err)
		}
	}
	if err := zipper.Close(); err != nil {
		t.Fatal(err)
	}
	return dst.Bytes()
}
