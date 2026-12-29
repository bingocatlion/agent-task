package httpapi

import (
	"encoding/json"
	"net/http"
	"testing"

	"agentflow/internal/domain"
	"agentflow/internal/spacetimelinestore"
)

func TestSpaceTimelineRoutesScopeAndStorageFailures(t *testing.T) {
	f := cvBNewHTTPFixture(t)
	room := domain.ChatRoom{ID: "timeline-route-room", ProjectID: "platform", Name: "Timeline"}
	other := domain.ChatRoom{ID: "timeline-route-other", ProjectID: room.ProjectID, Name: "Other"}
	for _, item := range []domain.ChatRoom{room, other} {
		if err := f.s.PutRoom(item); err != nil {
			t.Fatal(err)
		}
	}

	base, foreign := "/api/spaces/"+room.ID, "/api/spaces/"+other.ID
	request := func(method, path string, body any, want int, out any) {
		t.Helper()
		rec := cvBRequest(t, f, method, path, body, true)
		if rec.Code != want {
			t.Fatalf("%s %s: %d want %d: %s", method, path, rec.Code, want, rec.Body.String())
		}
		if out != nil {
			if err := json.Unmarshal(rec.Body.Bytes(), out); err != nil {
				t.Fatalf("%s %s returned invalid response: %v", method, path, err)
			}
		}
	}

	var origin struct{ Message domain.ChatMessage }
	request(http.MethodPost, base+"/messages", map[string]any{"body": "Origin for discussion"}, http.StatusCreated, &origin)
	anchor := map[string]any{"messageId": origin.Message.ID}
	var thread, repeat domain.SpaceThread
	request(http.MethodPost, base+"/threads", anchor, http.StatusOK, &thread)
	request(http.MethodPost, base+"/threads", anchor, http.StatusOK, &repeat)
	if thread.ID == "" || repeat.ID != thread.ID || thread.MessageID != origin.Message.ID || thread.Title != origin.Message.Body {
		t.Fatalf("anchor thread = %+v, replay = %+v", thread, repeat)
	}
	request(http.MethodPost, foreign+"/threads", anchor, http.StatusBadRequest, nil)
	request(http.MethodGet, foreign+"/messages?threadId="+thread.ID, nil, http.StatusNotFound, nil)
	post := map[string]any{"threadId": thread.ID, "body": "Thread-only reply"}
	request(http.MethodPost, foreign+"/messages", post, http.StatusNotFound, nil)
	request(http.MethodPost, base+"/messages", post, http.StatusCreated, nil)
	var main, replies []domain.ChatMessage
	request(http.MethodGet, base+"/messages", nil, http.StatusOK, &main)
	request(http.MethodGet, base+"/messages?threadId="+thread.ID, nil, http.StatusOK, &replies)
	if len(main) != 1 || main[0].ID != origin.Message.ID || len(replies) != 1 || replies[0].Body != "Thread-only reply" {
		t.Fatalf("main timeline = %+v, thread timeline = %+v", main, replies)
	}
	var summaries []spacetimelinestore.ThreadSummary
	request(http.MethodGet, base+"/threads", nil, http.StatusOK, &summaries)
	if len(summaries) != 1 || summaries[0].ID != thread.ID || summaries[0].Count != 1 {
		t.Fatalf("thread summaries = %+v", summaries)
	}

	before, err := f.s.TimelineRoom(t.Context(), room.ID)
	if err != nil {
		t.Fatal(err)
	}
	execSQL := func(sql string) {
		t.Helper()
		if err := f.s.DB.Exec(sql).Error; err != nil {
			t.Fatal(err)
		}
	}
	execSQL(`CREATE TRIGGER fail_thread_message BEFORE INSERT ON chat_messages
		BEGIN SELECT RAISE(FAIL, 'forced timeline failure'); END`)
	request(http.MethodPost, base+"/messages", post, http.StatusInternalServerError, nil)
	after, err := f.s.TimelineRoom(t.Context(), room.ID)
	if err != nil || !after.UpdatedAt.Equal(before.UpdatedAt) {
		t.Fatalf("room after rolled-back post = %+v, %v", after, err)
	}
	request(http.MethodGet, base+"/threads", nil, http.StatusOK, &summaries)
	if len(summaries) != 1 || summaries[0].Count != 1 {
		t.Fatalf("thread summaries after rolled-back post = %+v", summaries)
	}
	execSQL("DROP TRIGGER fail_thread_message")

	// The original room route must commit the same timeline and room update
	// together even when the room write is the operation that fails.
	legacy := "/api/rooms/" + room.ID + "/messages"
	legacyPost := map[string]any{"body": "Legacy room reply"}
	execSQL(`CREATE TRIGGER fail_legacy_room_touch BEFORE UPDATE ON chat_rooms
		BEGIN SELECT RAISE(FAIL, 'forced room metadata failure'); END`)
	request(http.MethodPost, legacy, legacyPost, http.StatusInternalServerError, nil)
	request(http.MethodGet, base+"/messages", nil, http.StatusOK, &main)
	if len(main) != 1 || main[0].ID != origin.Message.ID {
		t.Fatalf("failed room write left a timeline message: %+v", main)
	}
	execSQL("DROP TRIGGER fail_legacy_room_touch")
	var legacyReply domain.ChatMessage
	request(http.MethodPost, legacy, legacyPost, http.StatusCreated, &legacyReply)
	request(http.MethodGet, base+"/messages", nil, http.StatusOK, &main)
	retried, err := f.s.TimelineRoom(t.Context(), room.ID)
	if err != nil || len(main) != 2 || main[1].ID != legacyReply.ID || main[1].Body != "Legacy room reply" ||
		!retried.UpdatedAt.Equal(legacyReply.CreatedAt) {
		t.Fatalf("room retry did not commit a matching timeline and timestamp: room=%+v, timeline=%+v, error=%v", retried, main, err)
	}

	execSQL("ALTER TABLE space_threads RENAME TO unavailable_threads")
	request(http.MethodGet, base+"/threads", nil, http.StatusInternalServerError, nil)
	request(http.MethodGet, base, nil, http.StatusInternalServerError, nil)
	request(http.MethodPost, base+"/threads", anchor, http.StatusInternalServerError, nil)
	request(http.MethodGet, base+"/messages?threadId="+thread.ID, nil, http.StatusInternalServerError, nil)
	request(http.MethodPost, base+"/messages", post, http.StatusInternalServerError, nil)
	execSQL("ALTER TABLE unavailable_threads RENAME TO space_threads")

	execSQL("ALTER TABLE chat_messages RENAME TO unavailable_messages")
	request(http.MethodGet, base+"/messages", nil, http.StatusInternalServerError, nil)
	request(http.MethodGet, base+"/threads", nil, http.StatusInternalServerError, nil)
	request(http.MethodGet, base+"/lanes", nil, http.StatusInternalServerError, nil)
	execSQL("ALTER TABLE unavailable_messages RENAME TO chat_messages")
	request(http.MethodPost, base+"/messages", post, http.StatusCreated, nil)
	request(http.MethodGet, base+"/threads", nil, http.StatusOK, &summaries)
	if len(summaries) != 1 || summaries[0].Count != 2 {
		t.Fatalf("thread summaries after recovery = %+v", summaries)
	}
}
