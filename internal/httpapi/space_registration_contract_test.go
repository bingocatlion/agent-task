package httpapi

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"agentflow/internal/domain"
)

func TestSpaceRegistrationRoutesLegacyAndRollback(t *testing.T) {
	f := cvBNewHTTPFixture(t)
	project, ok := f.s.Project("platform")
	if !ok {
		t.Fatal("fixture project missing")
	}
	legacy := domain.ChatRoom{ID: "legacy-registration-route", ProjectID: project.ID, Name: "Legacy", CreatedBy: f.user.ID}
	if err := f.s.PutRoom(legacy); err != nil {
		t.Fatal(err)
	}
	base := "/api/spaces/" + legacy.ID
	request := func(method, path string, body any, want int) []byte {
		t.Helper()
		rec := cvBRequest(t, f, method, path, body, true)
		if rec.Code != want {
			t.Fatalf("%s %s returned %d, want %d: %s", method, path, rec.Code, want, rec.Body.String())
		}
		return rec.Body.Bytes()
	}
	read := func() spaceView {
		t.Helper()
		var view spaceView
		if err := json.Unmarshal(request(http.MethodGet, base, nil, http.StatusOK), &view); err != nil {
			t.Fatal(err)
		}
		return view
	}
	if view := read(); view.ID != legacy.ID || view.Title != legacy.Name || view.Requirement != nil {
		t.Fatalf("legacy room response = %+v", view)
	}
	if _, ok := f.s.Space(legacy.ID); ok {
		t.Fatal("request registered a legacy room during read")
	}
	request(http.MethodPatch, base, map[string]any{"title": "Rejected", "summary": strings.Repeat("a", 4001)}, http.StatusBadRequest)
	if view := read(); view.Title != legacy.Name {
		t.Fatalf("rejected request changed room title: %+v", view)
	}

	execSQL := func(sql string) {
		t.Helper()
		if err := f.s.DB.Exec(sql).Error; err != nil {
			t.Fatal(err)
		}
	}
	execSQL(`CREATE TRIGGER registration_fail_late BEFORE UPDATE ON chat_rooms
		BEGIN SELECT RAISE(FAIL, 'forced room metadata failure'); END`)
	request(http.MethodPatch, base, map[string]any{"title": "Rolled back", "summary": "rolled back"}, http.StatusInternalServerError)
	if _, ok := f.s.Space(legacy.ID); ok {
		t.Fatal("failed PATCH left registered metadata")
	}
	if view := read(); view.Title != legacy.Name || view.Summary != "" {
		t.Fatalf("failed PATCH left metadata: %+v", view)
	}
	execSQL("DROP TRIGGER registration_fail_late")
	request(http.MethodPatch, base, map[string]any{"title": "Renamed", "summary": "New summary", "pinned": true}, http.StatusOK)
	if view := read(); view.Title != "Renamed" || view.Summary != "New summary" || !view.Pinned {
		t.Fatalf("successful PATCH returned stale metadata: %+v", view)
	}

	issue := domain.Issue{ID: "registration-route-issue", Title: "Linked", ProjectID: project.ID,
		Status: "todo", Kind: "issue", Source: "local", Priority: "medium"}
	if err := f.s.PutIssue(issue); err != nil {
		t.Fatal(err)
	}
	create := map[string]any{"projectId": project.ID, "title": "Registered", "issueId": issue.ID}
	execSQL(`CREATE TRIGGER registration_note_failure BEFORE INSERT ON chat_messages
		BEGIN SELECT RAISE(FAIL, 'forced registration milestone failure'); END`)
	createRequirement := map[string]any{"title": "Atomic requirement", "priority": "high"}
	issueCount := len(f.s.Issues())
	request(http.MethodPost, base+"/requirement", createRequirement, http.StatusInternalServerError)
	if view := read(); view.Requirement != nil || len(f.s.Issues()) != issueCount || len(f.s.Messages(legacy.ID, 20)) != 0 {
		t.Fatalf("failed requirement left persisted changes: %+v", view)
	}
	request(http.MethodPost, "/api/spaces", create, http.StatusInternalServerError)
	if rooms := f.s.Rooms(project.ID); len(rooms) != 1 {
		t.Fatalf("registration failure orphaned a room: %+v", rooms)
	}
	execSQL("DROP TRIGGER registration_note_failure")
	var linked spaceView
	if err := json.Unmarshal(request(http.MethodPost, base+"/requirement", createRequirement, http.StatusCreated), &linked); err != nil {
		t.Fatal(err)
	}
	if linked.Requirement == nil || linked.Requirement.Title != "Atomic requirement" || len(f.s.Issues()) != issueCount+1 {
		t.Fatalf("requirement retry failed to commit exactly one issue: %+v", linked)
	}
	if notes := f.s.Messages(legacy.ID, 20); len(notes) != 1 || notes[0].IssueID != linked.Requirement.ID || notes[0].IssueNumber != linked.Requirement.Number {
		t.Fatalf("requirement retry did not commit one matching milestone: %+v", notes)
	}
	request(http.MethodPost, base+"/requirement", createRequirement, http.StatusConflict)
	var registered, reused spaceView
	if err := json.Unmarshal(request(http.MethodPost, "/api/spaces", create, http.StatusCreated), &registered); err != nil {
		t.Fatal(err)
	}
	create["members"] = []map[string]any{{"userId": 99991}}
	if err := json.Unmarshal(request(http.MethodPost, "/api/spaces", create, http.StatusOK), &reused); err != nil {
		t.Fatal(err)
	}
	if registered.ID == "" || registered.ID != reused.ID || registered.Requirement == nil ||
		len(registered.Members) != 1 || registered.Members[0].SpaceID != registered.ID ||
		registered.Members[0].AddedAt.IsZero() || len(reused.Members) != 1 {
		t.Fatalf("registered = %+v; reopened = %+v", registered, reused)
	}
	execSQL("ALTER TABLE chat_messages RENAME TO unavailable_registration_messages")
	request(http.MethodGet, "/api/spaces/"+registered.ID+"/attachments/"+strings.Repeat("a", 32), nil, http.StatusInternalServerError)
}
