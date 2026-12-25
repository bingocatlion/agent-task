package httpapi

import (
	"encoding/json"
	"net/http"
	"testing"

	"agentflow/internal/domain"
)

func TestSpaceArtifactStorageScopeAndReadFailures(t *testing.T) {
	f := cvBNewHTTPFixture(t)
	room := domain.ChatRoom{ID: "artifact-contract-room", ProjectID: "platform", Name: "Artifacts"}
	other := domain.ChatRoom{ID: "artifact-contract-other", ProjectID: room.ProjectID, Name: "Other"}
	for _, item := range []domain.ChatRoom{room, other} {
		if err := f.s.PutRoom(item); err != nil {
			t.Fatal(err)
		}
	}

	base := "/api/spaces/" + room.ID + "/artifacts"
	body := spaceArtifactRequest{Kind: "doc", Title: "Contract", Format: "text", Body: "one"}
	created := cvBRequest(t, f, http.MethodPost, base, body, true)
	var artifact domain.SpaceArtifact
	if err := json.Unmarshal(created.Body.Bytes(), &artifact); err != nil || created.Code != http.StatusCreated || artifact.Version != 1 {
		t.Fatalf("create: %d %s (%v)", created.Code, created.Body.String(), err)
	}
	item := base + "/" + artifact.ID
	body.Body, body.BaseVersion = "two", 1
	if rec := cvBRequest(t, f, http.MethodPut, item, body, true); rec.Code != http.StatusOK {
		t.Fatalf("update: %d %s", rec.Code, rec.Body.String())
	}
	if rec := cvBRequest(t, f, http.MethodPut, item, body, true); rec.Code != http.StatusConflict {
		t.Fatalf("stale update: %d %s", rec.Code, rec.Body.String())
	}
	if rec := cvBRequest(t, f, http.MethodGet, item+"/raw?version=1", nil, true); rec.Code != http.StatusOK || rec.Body.String() != "one" {
		t.Fatalf("first revision: %d %s", rec.Code, rec.Body.String())
	}

	otherItem := "/api/spaces/" + other.ID + "/artifacts/" + artifact.ID
	for _, path := range []string{base + "/missing", otherItem, otherItem + "/revisions/1", otherItem + "/raw?version=1"} {
		if rec := cvBRequest(t, f, http.MethodGet, path, nil, true); rec.Code != http.StatusNotFound {
			t.Errorf("GET %s: %d %s", path, rec.Code, rec.Body.String())
		}
	}
	if rec := cvBRequest(t, f, http.MethodGet, otherItem+"/revisions", nil, true); rec.Code != http.StatusOK || rec.Body.String() != "[]" {
		t.Errorf("cross-space revisions: %d %s", rec.Code, rec.Body.String())
	}
	for _, method := range []string{http.MethodPut, http.MethodDelete} {
		if rec := cvBRequest(t, f, method, otherItem, body, true); rec.Code != http.StatusNotFound {
			t.Errorf("%s cross-space artifact: %d %s", method, rec.Code, rec.Body.String())
		}
	}

	if err := f.s.DB.Exec("ALTER TABLE space_artifact_revisions RENAME TO unavailable_revisions").Error; err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{item + "/revisions", item + "/revisions/1", item + "/raw?version=1"} {
		if rec := cvBRequest(t, f, http.MethodGet, path, nil, true); rec.Code != http.StatusInternalServerError {
			t.Errorf("GET %s with unavailable revisions: %d %s", path, rec.Code, rec.Body.String())
		}
	}
	if rec := cvBRequest(t, f, http.MethodDelete, item, nil, true); rec.Code != http.StatusInternalServerError {
		t.Fatalf("delete with unavailable revisions: %d %s", rec.Code, rec.Body.String())
	}
	if rec := cvBRequest(t, f, http.MethodGet, item+"/raw", nil, true); rec.Code != http.StatusOK || rec.Body.String() != "two" {
		t.Fatalf("current artifact after failed delete: %d %s", rec.Code, rec.Body.String())
	}
	if err := f.s.DB.Exec("ALTER TABLE unavailable_revisions RENAME TO space_artifact_revisions").Error; err != nil {
		t.Fatal(err)
	}
	if rec := cvBRequest(t, f, http.MethodDelete, item, nil, true); rec.Code != http.StatusOK {
		t.Fatalf("delete: %d %s", rec.Code, rec.Body.String())
	}
	if rec := cvBRequest(t, f, http.MethodGet, item+"/raw?version=1", nil, true); rec.Code != http.StatusNotFound {
		t.Fatalf("raw revision after delete: %d %s", rec.Code, rec.Body.String())
	}
	if err := f.s.DB.Exec("ALTER TABLE space_artifacts RENAME TO unavailable_artifacts").Error; err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{base, item, item + "/raw", "/api/spaces/" + room.ID} {
		if rec := cvBRequest(t, f, http.MethodGet, path, nil, true); rec.Code != http.StatusInternalServerError {
			t.Errorf("GET %s with unavailable artifacts: %d %s", path, rec.Code, rec.Body.String())
		}
	}
}

func TestSpaceArtifactStorageAtomicAnnouncement(t *testing.T) {
	f := cvBNewHTTPFixture(t)
	room := domain.ChatRoom{ID: "artifact-contract-announcement", ProjectID: "platform", Name: "Announcements"}
	if err := f.s.PutRoom(room); err != nil {
		t.Fatal(err)
	}
	before, ok := f.s.Room(room.ID)
	if !ok {
		t.Fatal("room missing")
	}
	base := "/api/spaces/" + room.ID + "/artifacts"
	body := spaceArtifactRequest{Kind: "doc", Title: "HTTP artifact", Format: "text", Body: "hello"}
	session := &AgentToolSession{Mode: AgentToolAssistant, UserID: f.user.ID, User: f.user, ProjectID: room.ProjectID, SpaceID: room.ID}
	if err := agentToolSessions.create(session); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(session.Close)

	publish := func(wantError bool) {
		t.Helper()
		request := json.RawMessage(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"workbench_publish_artifact","arguments":{"title":"Assistant artifact","body":"hello"}}}`)
		rec := cvBRequest(t, f, http.MethodPost, "/internal/agent-tools/"+session.Token+"/mcp", request, false)
		var response struct {
			Result *struct {
				IsError bool `json:"isError"`
			} `json:"result"`
		}
		err := json.Unmarshal(rec.Body.Bytes(), &response)
		if err != nil || rec.Code != http.StatusOK || response.Result == nil || response.Result.IsError != wantError {
			t.Fatalf("publish: %d %s (%v)", rec.Code, rec.Body.String(), err)
		}
	}

	if err := f.s.DB.Exec(`CREATE TRIGGER fail_artifact_touch BEFORE UPDATE OF updated_at ON chat_rooms
		BEGIN SELECT RAISE(FAIL, 'forced room update failure'); END`).Error; err != nil {
		t.Fatal(err)
	}
	if rec := cvBRequest(t, f, http.MethodPost, base, body, true); rec.Code != http.StatusInternalServerError {
		t.Fatalf("create with failed room touch: %d %s", rec.Code, rec.Body.String())
	}
	publish(true)
	for _, table := range []string{"space_artifacts", "space_artifact_revisions", "chat_messages"} {
		var count int64
		if err := f.s.DB.Table(table).Count(&count).Error; err != nil || count != 0 {
			t.Errorf("%s after rolled back publication: %d rows, %v", table, count, err)
		}
	}
	if after, ok := f.s.Room(room.ID); !ok || !after.UpdatedAt.Equal(before.UpdatedAt) {
		t.Errorf("room changed on failed publications: before %v, after %v", before.UpdatedAt, after.UpdatedAt)
	}

	if err := f.s.DB.Exec("DROP TRIGGER fail_artifact_touch").Error; err != nil {
		t.Fatal(err)
	}
	if rec := cvBRequest(t, f, http.MethodPost, base, body, true); rec.Code != http.StatusCreated {
		t.Fatalf("create after recovery: %d %s", rec.Code, rec.Body.String())
	}
	publish(false)
	messages := f.s.Messages(room.ID, 10)
	if len(messages) != 2 {
		t.Fatalf("announcements after recovery: %+v", messages)
	}
	for _, msg := range messages {
		revision, err := f.s.SpaceArtifactRevision(t.Context(), room.ID, msg.ArtifactID, msg.ArtifactVersion)
		if err != nil || msg.Kind != domain.ChatKindArtifact || revision.Version != 1 || revision.Body != "hello" {
			t.Errorf("announcement %+v points to revision %+v, %v", msg, revision, err)
		}
	}
}
