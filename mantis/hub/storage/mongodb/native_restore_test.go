// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"archive/zip"
	"bytes"
	"context"
	"errors"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestMongoRestoreBatchKeepsProgressAndDocumentsInOneTransaction(t *testing.T) {
	const archive = "fixture-archive"
	doc, err := bson.Marshal(bson.D{{Key: "_id", Value: "project"}})
	if err != nil {
		t.Fatal(err)
	}
	batch := []bson.Raw{doc}
	row := func(offset int64) bson.D {
		return reflectMongoValue(catalogRestoreRecord{Version: 1, State: mongoRestoreState, Archive: archive, Progress: map[string]int64{"projects": offset}})
	}
	ok := mongoWriteAccepted()
	failure := bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: 121}, {Key: "errmsg", Value: "validation failure"}}
	for _, tc := range []struct {
		name     string
		replies  []bson.D
		commands []string
		success  bool
	}{
		{name: "first commit", success: true, replies: []bson.D{row(0), ok, ok, ok},
			commands: []string{"findAndModify", "insert", "update", "commitTransaction"}},
		{name: "exact batch replay", success: true, replies: []bson.D{row(1), ok},
			commands: []string{"findAndModify", "commitTransaction"}},
		{name: "reply mismatch", replies: []bson.D{row(-1), ok}, commands: []string{"findAndModify", "abortTransaction"}},
		{name: "closed reservation", replies: []bson.D{reflectMongoValue(nil), ok}, commands: []string{"findAndModify", "abortTransaction"}},
		{name: "insert rejected", replies: []bson.D{row(0), failure, ok}, commands: []string{"findAndModify", "insert", "abortTransaction"}},
		{name: "progress write rejected", replies: []bson.D{row(0), ok, failure, ok},
			commands: []string{"findAndModify", "insert", "update", "abortTransaction"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, seen := mockTaskStore(t, tc.replies...)
			err := store.stageRestoreBatch(t.Context(), archive, "projects", 0, batch)
			if (err == nil) != tc.success || len(*seen) != len(tc.commands) {
				t.Fatalf("batch returned the wrong outcome: %v, commands %d", err, len(*seen))
			}
			txn := (*seen)[0].Command.Lookup("txnNumber").AsInt64()
			for i, action := range *seen {
				if action.CommandName != tc.commands[i] || action.Command.Lookup("txnNumber").AsInt64() != txn {
					t.Fatalf("command was outside the batch transaction: %s", action.CommandName)
				}
			}
		})
	}
}

func TestMongoRestoreDoesNotPublishIncompleteLedger(t *testing.T) {
	first := mongoRestoreBSONFixture(t, bson.D{{Key: "_id", Value: 1}, {Key: "restore_archive", Value: "older"}})
	second := mongoRestoreBSONFixture(t, bson.D{{Key: "_id", Value: 2}})
	both := restoreFixtureMember(t, append(bytes.Clone(first), second...))
	ok := mongoWriteAccepted()
	current := reflectMongoValue(catalogRestoreRecord{Progress: map[string]int64{"projects": 1}})
	short := reflectMongoValue(catalogRestoreRecord{Progress: map[string]int64{"projects": 0}})
	failed := bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: 121}, {Key: "errmsg", Value: "test validation failure"}}
	for _, tc := range []struct {
		name    string
		file    *zip.File
		replies []bson.D
	}{
		{name: "incomplete progress", file: both, replies: []bson.D{short, ok}},
		{name: "closed reservation", file: both, replies: []bson.D{reflectMongoValue(nil), ok}},
		{name: "replacement failed", file: both, replies: []bson.D{current, failed, ok}},
		{name: "subsequent ledger record failed", file: both, replies: []bson.D{current, ok, failed, ok}},
		{name: "missing ledger file"},
		{name: "no archived ledger rows", file: restoreFixtureMember(t, nil)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, seen := mockTaskStore(t, tc.replies...)
			err := store.publishCatalogRestore(t.Context(), "archive", map[string]int64{"projects": 1}, tc.file)
			if err == nil || len(*seen) != len(tc.replies) {
				t.Fatalf("restore reported publication before all ledger records committed: %v, commands %d", err, len(*seen))
			}
			if len(*seen) != 0 && (*seen)[len(*seen)-1].CommandName != "abortTransaction" {
				t.Fatal("failed ledger publication did not abort")
			}
		})
	}
}

func TestMongoRestoreRefusesMissingIDsAndMismatchInTargetCounts(t *testing.T) {
	ok := mongoWriteAccepted()
	progress := reflectMongoValue(catalogRestoreRecord{})
	errCommand := bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: 121}, {Key: "errmsg", Value: "test validation failure"}}
	withID := mongoRestoreBSONFixture(t, bson.M{"_id": "fixture"})
	withoutID := mongoRestoreBSONFixture(t, bson.M{"name": "missing"})
	for _, tc := range []struct {
		name    string
		body    []byte
		replies []bson.D
	}{
		{name: "missing identity", body: withoutID},
		{name: "batch insertion failed", body: withID, replies: []bson.D{progress, errCommand, ok}},
		{name: "target count unavailable", body: withID, replies: []bson.D{progress, ok, ok, ok, errCommand}},
		{name: "unexpected additional record", body: withID, replies: []bson.D{progress, ok, ok, ok,
			findTasksReply("projects", bson.M{"n": int64(2)})}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, seen := mockTaskStore(t, tc.replies...)
			n, err := store.stageRestoreCollection(t.Context(), "archive", "projects", restoreFixtureMember(t, tc.body))
			if n != 0 || err == nil || len(*seen) != len(tc.replies) {
				t.Fatalf("expected stage failure, got %d (%v), commands %d", n, err, len(*seen))
			}
		})
	}
}

func restoreFixtureMember(t *testing.T, data []byte) *zip.File {
	t.Helper()
	encoded := fixtureCatalogSnapshot(t, map[string][]byte{"fixture.bson": data})
	file, err := zip.NewReader(bytes.NewReader(encoded), int64(len(encoded)))
	if err != nil {
		t.Fatal(err)
	}
	return file.File[0]
}

func TestMongoRestoreRejectsInvalidArchiveBeforeDatabaseAccess(t *testing.T) {
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	data := []byte("partial archive")
	if _, err := fingerprintRestoreArchive(cancelled, bytes.NewReader(data), int64(len(data))); !errors.Is(err, context.Canceled) {
		t.Fatalf("hashing did not honor cancellation: %v", err)
	}
	if _, err := fingerprintRestoreArchive(t.Context(), bytes.NewReader(data), int64(len(data)+1)); err == nil {
		t.Fatal("fingerprint succeeded for a truncated archive")
	}
	store, seen := mockTaskStore(t)
	if _, err := store.RestoreCatalogSnapshot(t.Context(), bytes.NewReader(data), int64(len(data)), nil); err == nil || len(*seen) != 0 {
		t.Fatalf("malformed archive proceeded to DB writes: %v", err)
	}
}

func TestMongoRestoreReservationRecognizesConcurrentOperatorForSameArchive(t *testing.T) {
	plans, err := readCatalogs()
	if err != nil {
		t.Fatal(err)
	}
	def := plans[0].Ledger
	archive := "archive-collision"
	conflict := bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: 11000}, {Key: "errmsg", Value: "duplicate key"}}
	store, seen := mockTaskStore(t, findTasksReply(ledgerCollection), schemaCollectionReply(def, ""),
		schemaCollectionReply(def, ""), findTasksReply(ledgerCollection), conflict,
		findTasksReply(ledgerCollection, catalogRestoreRecord{Version: 1, Archive: archive, State: mongoRestoreState}))

	complete, err := store.reserveCatalogRestore(t.Context(), def, archive)

	if complete || err != nil || len(*seen) != 6 || (*seen)[4].CommandName != "insert" || (*seen)[5].CommandName != "find" {
		t.Fatalf("a concurrent reservation was not rechecked: %t (%v), commands %d", complete, err, len(*seen))
	}
	occupied, writes := mockTaskStore(t, findTasksReply(ledgerCollection), unvalidatedCollectionReply("foreign_data"))
	if _, err := occupied.reserveCatalogRestore(t.Context(), def, archive); err == nil || len(*writes) != 2 {
		t.Fatal("restore attempted to reserve a target with unrelated data")
	}
}
