// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"

	"agentflow/internal/domain"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
)

func TestMongoCommittedDispatchReadbackPinsSnapshot(t *testing.T) {
	type snapshotFind struct {
		collection string
		level      string
		at         bson.Timestamp
		startsTxn  bool
	}
	var armed atomic.Bool
	var headerRequestID int64
	var commands []snapshotFind
	var commits int
	var initialTimestamp bson.Timestamp
	var afterHeader func() error
	var updateErr error
	monitor := &event.CommandMonitor{
		Started: func(_ context.Context, command *event.CommandStartedEvent) {
			if !armed.Load() {
				return
			}
			if command.CommandName == "commitTransaction" {
				commits++
			}
			if command.CommandName != "find" {
				return
			}
			collection, _ := command.Command.Lookup("find").StringValueOK()
			concern, _ := command.Command.Lookup("readConcern").DocumentOK()
			level, _ := concern.Lookup("level").StringValueOK()
			seconds, increment, _ := concern.Lookup("atClusterTime").TimestampOK()
			startsTxn, _ := command.Command.Lookup("startTransaction").BooleanOK()
			commands = append(commands, snapshotFind{collection, level, bson.Timestamp{T: seconds, I: increment}, startsTxn})
			if collection == runSnapshots {
				headerRequestID = command.RequestID
			}
		},
		Succeeded: func(_ context.Context, command *event.CommandSucceededEvent) {
			if !armed.Load() || afterHeader == nil || command.CommandName != "find" || command.RequestID != headerRequestID {
				return
			}
			cursor, _ := command.Reply.Lookup("cursor").DocumentOK()
			seconds, increment, ok := cursor.Lookup("atClusterTime").TimestampOK()
			if !ok {
				seconds, increment, _ = command.Reply.Lookup("atClusterTime").TimestampOK()
			}
			initialTimestamp = bson.Timestamp{T: seconds, I: increment}
			// The writer has its own transaction. Suppress its monitor events
			// while recording the reader's subsequent snapshot commands.
			armed.Store(false)
			updateErr = afterHeader()
			afterHeader = nil
			armed.Store(true)
		},
	}
	ctx, repo := testRepo(t, monitor)
	if !repo.snapshotRead {
		t.Skip("requires MongoDB 8.0 snapshot sessions")
	}
	lifecycle, err := NewFixedTargetLifecycle(repo, FixedTargetSettings{})
	if err != nil {
		t.Fatal(err)
	}
	created := createTransferRun(t, ctx, repo, "dispatch-readback", "readback")
	const blobID, contents = "published-blob", "committed artifact content"
	if _, err := repo.SaveArtifactBlob(ctx, created.ID, blobID, strings.NewReader(contents)); err != nil {
		t.Fatal(err)
	}
	updated := created
	updated.Status = "succeeded"
	updated.Artifacts = []domain.Artifact{{ID: "artifact", RunID: created.ID, NodeID: "check", BlobID: blobID}}
	if err := repo.PutRun(updated); err != nil {
		t.Fatal(err)
	}
	settled, ok := repo.RunState(created.ID)
	if !ok || settled.Revision <= created.Revision || settled.Status != "succeeded" {
		t.Fatalf("fixture did not durably update the original run: found=%t revision=%d status=%q", ok, settled.Revision, settled.Status)
	}

	legacy, err := NewFixedTargetLifecycle(newRunsRepo(repo.db, executionReplicaPrimary{}), FixedTargetSettings{})
	if err != nil {
		t.Fatal(err)
	}
	armed.Store(true)
	old, found := legacy.RunStateAfterDispatch(created.ID, created.Revision)
	armed.Store(false)
	if !found || old.Revision != settled.Revision || len(commands) == 0 || !commands[0].startsTxn || commits != 1 {
		t.Fatalf("legacy readback did not use the original transaction: found=%t reads=%v commits=%d", found, commands, commits)
	}

	commands, commits = nil, 0
	armed.Store(true)
	_, found = lifecycle.RunStateAfterDispatch(created.ID, settled.Revision+1)
	armed.Store(false)
	if found || commits != 1 {
		t.Fatalf("readback accepted a revision below the acknowledged floor or skipped the recheck: found=%t commits=%d", found, commits)
	}

	commands, commits = nil, 0
	afterHeader = func() error { return repo.DeleteRun(created.ID) }
	armed.Store(true)
	current, found := lifecycle.RunStateAfterDispatch(created.ID, created.Revision)
	armed.Store(false)
	if updateErr != nil || afterHeader != nil {
		t.Fatalf("concurrent majority delete did not complete after the header read: %v", updateErr)
	}
	if !found || !sameRun(current, settled) || len(current.Artifacts) != 1 || current.Artifacts[0].Content != contents {
		t.Fatalf("readback lost the refreshed state or mixed projections: found=%t status=%q revision=%d artifacts=%d",
			found, current.Status, current.Revision, len(current.Artifacts))
	}
	collections := []string{runSnapshots, runEntries, artifactBlobs, artifactChunks}
	if initialTimestamp == (bson.Timestamp{}) || commits != 0 || len(commands) != len(collections) {
		t.Fatalf("expected a single pinned read-only session: initial=%v reads=%v commits=%d", initialTimestamp, commands, commits)
	}
	for index, command := range commands {
		want := bson.Timestamp{}
		if index > 0 {
			want = initialTimestamp
		}
		if command.collection != collections[index] || command.level != "snapshot" || command.startsTxn || command.at != want {
			t.Fatalf("read %d did not use the header snapshot: got %+v want collection=%s atClusterTime=%v", index, command, collections[index], want)
		}
	}
	if _, found := lifecycle.RunStateAfterDispatch(created.ID, created.Revision); found {
		t.Fatal("a fresh read after the delete returned the old run")
	}
}
