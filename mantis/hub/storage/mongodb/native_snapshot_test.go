// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"archive/zip"
	"bytes"
	"errors"
	"io"
	"slices"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestMongoCatalogSnapshotPinsTimeAcrossAllCollections(t *testing.T) {
	plans, err := readCatalogs()
	if err != nil {
		t.Fatal(err)
	}
	replies, ledger := catalogSnapshotAuditFixture(plans)
	names := []string{ledgerCollection}
	for _, plan := range plans {
		for _, def := range plan.Collections {
			names = append(names, def.Name)
		}
	}
	slices.Sort(names[1:])
	point := bson.Timestamp{T: 123, I: 17}
	ledgerReply := snapshotLedgerReplyForTest(ledger...)
	doc := bson.D{{Key: "_id", Value: "raw-fixture"}, {Key: "counter", Value: int64(9007199254740993)},
		{Key: "body", Value: bson.Binary{Subtype: 0, Data: []byte{0, 0xff}}}}
	raw, err := bson.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	replies = append(replies, ledgerReply)
	auditCommands := len(replies) - 1
	for _, name := range names[1:] {
		if name == taskCollection {
			replies = append(replies, findTasksReply(name, doc))
		} else {
			replies = append(replies, findTasksReply(name))
		}
	}
	store, seen := mockTaskStore(t, replies...)
	var dst bytes.Buffer

	status, err := store.DumpCatalogSnapshot(t.Context(), &dst)

	if err != nil || status.Version != len(plans) || len(status.History) != len(plans) {
		t.Fatalf("snapshot did not retain the catalog status: %+v (%v)", status, err)
	}
	if len(*seen) != len(replies) {
		t.Fatalf("unexpected number of commands: %d, want %d", len(*seen), len(replies))
	}
	reads := (*seen)[auditCommands:]
	session := reads[0].Command.Lookup("lsid").Document()
	for i, entry := range reads {
		cmd := entry.Command
		if entry.CommandName != "find" || cmd.Lookup("find").StringValue() != names[i] ||
			cmd.Lookup("readConcern", "level").StringValue() != "snapshot" ||
			!bytes.Equal(session, cmd.Lookup("lsid").Document()) {
			t.Fatalf("expected one read-only snapshot session for %q", names[i])
		}
		if i > 0 {
			tick, increment, ok := cmd.Lookup("readConcern", "atClusterTime").TimestampOK()
			if !ok || tick != point.T || increment != point.I {
				t.Fatalf("collection %q did not inherit the ledger snapshot time", names[i])
			}
		}
	}
	archive, err := zip.NewReader(bytes.NewReader(dst.Bytes()), int64(dst.Len()))
	if err != nil || len(archive.File) != len(names) {
		t.Fatalf("expected one archive entry per managed collection: %v", err)
	}
	for i, entry := range archive.File {
		if entry.Name != names[i]+".bson" {
			t.Fatalf("unexpected archive entry: %s", entry.Name)
		}
		if names[i] == taskCollection {
			got := readCatalogSnapshotEntry(t, entry)
			if !bytes.Equal(got, raw) {
				t.Fatal("archive altered the native BSON")
			}
		}
	}
}

func TestMongoCatalogSnapshotFailsWithoutPublishingAPartialArchive(t *testing.T) {
	plans, err := readCatalogs()
	if err != nil {
		t.Fatal(err)
	}
	audit, ledger := catalogSnapshotAuditFixture(plans)
	pinned := snapshotLedgerReplyForTest(ledger...)
	serverError := bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: 286}, {Key: "errmsg", Value: "SnapshotTooOld"}}
	collectionCursor := findTasksReply(catalogSnapshotCollections(plans)[0])
	collectionCursor[1].Value.(bson.D)[0].Value = int64(99)
	oldLedger := slices.Clone(ledger)
	oldLedger = oldLedger[:len(oldLedger)-1]
	for _, tc := range []struct {
		name     string
		replies  []bson.D
		extra    []bson.D
		putError error
	}{
		{name: "empty catalog", replies: []bson.D{findTasksReply("$cmd.listCollections")}},
		{name: "collection drift", replies: []bson.D{unvalidatedCollectionReply(ledgerCollection)}},
		{name: "snapshot ledger read error", replies: audit, extra: []bson.D{serverError}},
		{name: "snapshot time missing", replies: audit, extra: []bson.D{findTasksReply(ledgerCollection, ledger...)}},
		{name: "snapshot has fewer verified versions", replies: audit, extra: []bson.D{snapshotLedgerReplyForTest(oldLedger...)}},
		{name: "snapshot record type changed", replies: audit, extra: []bson.D{snapshotLedgerReplyForTest(bson.D{
			{Key: "_id", Value: "wrong-type"},
		})}},
		{name: "snapshot expired before first collection", replies: audit, extra: []bson.D{pinned, serverError}},
		{name: "snapshot expired during cursor iteration", replies: audit, extra: []bson.D{pinned, collectionCursor, serverError, mongoWriteAccepted()}},
		{name: "archive sink fails", replies: audit, extra: []bson.D{pinned}, putError: errors.New("destination full")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			replies := append(slices.Clone(tc.replies), tc.extra...)
			if tc.putError != nil {
				var names []string
				for _, plan := range plans {
					for _, def := range plan.Collections {
						names = append(names, def.Name)
					}
				}
				slices.Sort(names)
				for _, name := range names {
					replies = append(replies, findTasksReply(name))
				}
			}
			store, seen := mockTaskStore(t, replies...)
			var body bytes.Buffer
			var dest io.Writer = &body
			if tc.putError != nil {
				dest = catalogFailedWriter{err: tc.putError}
			}
			status, err := store.DumpCatalogSnapshot(t.Context(), dest)
			if err == nil || status.Version != 0 || len(*seen) > len(replies) ||
				(tc.putError != nil && !errors.Is(err, tc.putError)) {
				t.Fatalf("failed backup reported completion: %+v (%v), commands %d", status, err, len(*seen))
			}
			if _, err := zip.NewReader(bytes.NewReader(body.Bytes()), int64(body.Len())); err == nil {
				t.Fatal("incomplete snapshot was published as a readable archive")
			}
		})
	}
}

func snapshotLedgerReplyForTest(rows ...any) bson.D {
	reply := findTasksReply(ledgerCollection, rows...)
	cursor := reply[1].Value.(bson.D)
	reply[1].Value = append(cursor, bson.E{Key: "atClusterTime", Value: bson.Timestamp{T: 123, I: 17}})
	return reply
}

type catalogFailedWriter struct{ err error }

func (w catalogFailedWriter) Write([]byte) (int, error) { return 0, w.err }

func catalogSnapshotAuditFixture(plans []migrationCatalog) ([]bson.D, []any) {
	now := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	ledger := make([]any, 0, len(plans))
	for _, plan := range plans {
		ledger = append(ledger, ledgerRecord{Version: plan.Version, SHA256: plan.Digest,
			State: appliedState, PreparedAt: now, AppliedAt: &now})
	}
	replies := []bson.D{schemaCollectionReply(plans[0].Ledger, ""), findTasksReply(ledgerCollection, ledger...)}
	for _, plan := range plans {
		replies = append(replies, catalogStructureReplies(plan)...)
	}
	return replies, ledger
}

func readCatalogSnapshotEntry(t *testing.T, entry *zip.File) []byte {
	t.Helper()
	reader, err := entry.Open()
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(reader)
	if err != nil {
		t.Fatal(err)
	}
	if err := reader.Close(); err != nil {
		t.Fatal(err)
	}
	return got
}
