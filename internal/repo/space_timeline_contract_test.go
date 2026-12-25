// SPDX-License-Identifier: GPL-3.0-only

package repo

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/spaceartifactstore"
	"agentflow/internal/spacetimelinestore"

	"gorm.io/gorm/clause"
)

func TestSQLiteSpaceTimelineContract(t *testing.T) {
	testSpaceTimelineContract(t, openSQLiteContractFixture(t))
}

func TestMySQLSpaceTimelineContract(t *testing.T) {
	testSpaceTimelineContract(t, openMySQLContractFixture(t, "MANTIS_EXECUTION_TEST_SPACE_TIMELINE_MYSQL_DSN"))
}

func TestPostgresSpaceTimelineContract(t *testing.T) {
	testSpaceTimelineContract(t, openPostgresContractFixture(t, "MANTIS_EXECUTION_TEST_SPACE_TIMELINE_POSTGRES_DSN"))
}

func testSpaceTimelineContract(t *testing.T, open func() (*Store, error)) {
	t.Helper()
	ctx := t.Context()
	first, err := open()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(first.Close)
	peer, err := open()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(peer.Close)
	var store, alternate spacetimelinestore.Store = first.SpacesRepo, peer.SpacesRepo

	const projectID, roomID, otherRoomID = "timeline-contract-project", "timeline-contract-room", "timeline-contract-other"
	for _, id := range []string{roomID, otherRoomID} {
		if err := first.PutRoom(domain.ChatRoom{ID: id, ProjectID: projectID, Name: id}); err != nil {
			t.Fatal(err)
		}
	}
	t.Run("reject_wrong_project_with_room_locked", func(t *testing.T) {
		testCollaborationWritesRejectWrongProject(t, first, peer, roomID, strings.ToUpper(projectID))
	})
	stamp := time.Date(2026, 2, 3, 16, 0, 0, 0, time.UTC)
	// An older main-timeline row may have a NULL thread column.
	origin := domain.ChatMessage{ID: "contract-origin", RoomID: roomID, Body: "Older main message", Kind: domain.ChatKindText, CreatedAt: stamp}
	legacyRow := chatMessageRow{ID: origin.ID, RoomID: roomID, Kind: origin.Kind, Payload: mustJSON(origin), Created: &stamp}
	if err := first.DB.Omit("ThreadID").Create(&legacyRow).Error; err != nil {
		t.Fatal(err)
	}
	dispatch := domain.ChatMessage{ID: "contract-dispatch", RoomID: roomID, RunID: "contract-run", WorkflowName: "Workflow title",
		Kind: domain.ChatKindDispatch, CreatedAt: stamp.Add(time.Minute)}
	if err := first.PutMessage(dispatch); err != nil {
		t.Fatal(err)
	}

	proposed := domain.SpaceThread{ID: "contract-anchor-a", SpaceID: roomID, MessageID: origin.ID, CreatedBy: 42}
	otherProposal := proposed
	otherProposal.ID = "contract-anchor-b"
	type attempt struct {
		thread domain.SpaceThread
		err    error
	}
	results := make(chan attempt, 2)
	start := make(chan struct{})
	for _, contender := range []struct {
		store    spacetimelinestore.Store
		proposal domain.SpaceThread
	}{{store, proposed}, {alternate, otherProposal}} {
		go func() {
			<-start
			thread, err := contender.store.EnsureSpaceThread(ctx, projectID, contender.proposal)
			results <- attempt{thread, err}
		}()
	}
	close(start)
	a, b := <-results, <-results
	if a.err != nil || b.err != nil || a.thread.ID == "" || a.thread.ID != b.thread.ID ||
		a.thread.MessageID != origin.ID || a.thread.Title != origin.Body {
		t.Fatalf("concurrent anchor opens = %+v and %+v", a, b)
	}
	anchor := a.thread
	run, err := store.EnsureSpaceThread(ctx, projectID, domain.SpaceThread{ID: "contract-run-thread", SpaceID: roomID, RunID: dispatch.RunID})
	if err != nil || run.RunID != dispatch.RunID || run.Title != dispatch.WorkflowName {
		t.Fatalf("run thread = %+v, %v", run, err)
	}
	retryRun := run
	retryRun.ID = "contract-unneeded-thread"
	if retry, err := alternate.EnsureSpaceThread(ctx, projectID, retryRun); err != nil || retry.ID != run.ID {
		t.Fatalf("reopened run thread = %+v, %v", retry, err)
	}
	if _, err := store.EnsureSpaceThread(ctx, "wrong-project", proposed); !errors.Is(err, spacetimelinestore.ErrNotFound) {
		t.Fatalf("cross-project thread open error = %v", err)
	}
	foreignProposal := proposed
	foreignProposal.SpaceID = otherRoomID
	if _, err := store.EnsureSpaceThread(ctx, projectID, foreignProposal); !errors.Is(err, spacetimelinestore.ErrInvalidOrigin) {
		t.Fatalf("cross-room anchor error = %v", err)
	}
	if _, err := alternate.SpaceTimeline(ctx, otherRoomID, anchor.ID, 5); !errors.Is(err, spacetimelinestore.ErrNotFound) {
		t.Fatalf("cross-room timeline error = %v", err)
	}

	msg := domain.ChatMessage{ID: "contract-thread-a", RoomID: roomID, ThreadID: anchor.ID, Body: "First", Kind: domain.ChatKindText, CreatedAt: stamp.Add(2 * time.Minute)}
	foreignMessage := msg
	foreignMessage.RoomID = otherRoomID
	if _, err := store.PostSpaceMessage(ctx, projectID, foreignMessage); !errors.Is(err, spacetimelinestore.ErrNotFound) {
		t.Fatalf("cross-room post error = %v", err)
	}
	if _, err := store.PostSpaceMessage(ctx, "wrong-project", msg); !errors.Is(err, spacetimelinestore.ErrNotFound) {
		t.Fatalf("cross-project post error = %v", err)
	}
	for _, id := range []string{msg.ID, "contract-thread-c", "contract-thread-b"} {
		post := msg
		post.ID = id
		if _, err := store.PostSpaceMessage(ctx, projectID, post); err != nil {
			t.Fatal(err)
		}
	}
	page, err := alternate.SpaceTimeline(ctx, roomID, anchor.ID, 2)
	if err != nil || len(page) != 2 || page[0].ID != "contract-thread-b" || page[1].ID != "contract-thread-c" || page[1].Body != msg.Body {
		t.Fatalf("latest thread page ordered by creation and ID = %+v, %v", page, err)
	}
	main, err := alternate.SpaceTimeline(ctx, roomID, "", 200)
	if err != nil || len(main) != 2 || main[0].ID != origin.ID || main[1].ID != dispatch.ID {
		t.Fatalf("main timeline = %+v, %v", main, err)
	}
	summaries, err := alternate.SpaceThreadSummaries(ctx, roomID)
	if err != nil || len(summaries) != 2 || summaries[0].ID != anchor.ID || summaries[0].Count != 3 ||
		summaries[1].ID != run.ID || summaries[1].Count != 0 {
		t.Fatalf("thread summaries = %+v, %v", summaries, err)
	}
	before, err := alternate.TimelineRoom(ctx, roomID)
	if err != nil || !before.UpdatedAt.After(stamp) {
		t.Fatalf("room after timeline posts = %+v, %v", before, err)
	}
	var indexed chatRoomRow
	if err := peer.DB.Where("id = ?", roomID).Take(&indexed).Error; err != nil || indexed.Updated == nil ||
		indexed.Updated.Sub(before.UpdatedAt).Abs() > time.Millisecond {
		t.Fatalf("room's indexed timestamp = %v, %v", indexed.Updated, err)
	}

	// The room touch precedes the insert. Reusing a persisted message ID
	// forces the primary key to reject the insert and the touch to roll back.
	msg.Body = "This must not overwrite the old message"
	if _, err := store.PostSpaceMessage(ctx, projectID, msg); err == nil {
		t.Fatal("post with a duplicate message ID succeeded")
	}
	after, err := alternate.TimelineRoom(ctx, roomID)
	if err != nil || !after.UpdatedAt.Equal(before.UpdatedAt) {
		t.Fatalf("room timestamp after rejected insert = %+v, %v", after, err)
	}
	old, ok := peer.Message(roomID, msg.ID)
	if !ok || old.Body != "First" || old.ThreadID != anchor.ID {
		t.Fatalf("existing timeline message changed: %+v", old)
	}
	msg.ID = "contract-thread-new"
	if _, err := store.PostSpaceMessage(ctx, projectID, msg); err != nil {
		t.Fatalf("post recovered after new message ID: %v", err)
	}
}

func testCollaborationWritesRejectWrongProject(t *testing.T, first, peer *Store, roomID, wrongProject string) {
	t.Helper()
	held := first.DB.WithContext(t.Context()).Begin()
	if held.Error != nil {
		t.Fatal(held.Error)
	}
	defer held.Rollback()
	if _, err := collaborationRoom(held.Clauses(clause.Locking{Strength: "UPDATE"}), roomID); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	thread := domain.SpaceThread{ID: "denied-thread", SpaceID: roomID, Title: "Denied"}
	if _, err := peer.EnsureSpaceThread(ctx, wrongProject, thread); !errors.Is(err, spacetimelinestore.ErrNotFound) {
		t.Fatalf("wrong project thread write waited for the locked room or changed it: %v", err)
	}
	message := domain.ChatMessage{ID: "denied-message", RoomID: roomID, Kind: domain.ChatKindText, Body: "Denied"}
	if _, err := peer.PostSpaceMessage(ctx, wrongProject, message); !errors.Is(err, spacetimelinestore.ErrNotFound) {
		t.Fatalf("wrong project message write waited for the locked room or changed it: %v", err)
	}
	artifact := domain.SpaceArtifact{ID: "denied-artifact", SpaceID: roomID, Kind: "doc", Title: "Denied"}
	if _, err := peer.WriteSpaceArtifact(ctx, wrongProject, artifact, 0, nil); !errors.Is(err, spaceartifactstore.ErrNotFound) {
		t.Fatalf("wrong project artifact write waited for the locked room or changed it: %v", err)
	}
}
