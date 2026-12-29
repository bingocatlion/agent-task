// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"errors"
	"net/http"
	"os"
	"strings"
	"testing"

	"agentflow/internal/domain"
	"agentflow/internal/engine"
	"agentflow/internal/notification"
	"agentflow/internal/repo"
	"agentflow/internal/runtime"
	"agentflow/internal/spaceartifactstore"
)

func TestCollaborationUsesSelectedStorage(t *testing.T) {
	testCollaborationUsesSelectedStorage(t, cvAStore(t))
}

func TestCollaborationUsesSelectedMySQL(t *testing.T) {
	t.Setenv("AGENTFLOW_TEST_MYSQL_DSN", os.Getenv("MANTIS_EXECUTION_TEST_SPACE_REGISTRATION_MYSQL_DSN"))
	testCollaborationUsesSelectedStorage(t, openSelectedMySQLFixture(t))
}

func TestCollaborationUsesSelectedPostgres(t *testing.T) {
	t.Setenv("MANTIS_EXECUTION_TEST_POSTGRES_CATALOG_DSN", os.Getenv("MANTIS_EXECUTION_TEST_SPACE_REGISTRATION_POSTGRES_DSN"))
	testCollaborationUsesSelectedStorage(t, openSelectedPostgresFixture(t))
}

func testCollaborationUsesSelectedStorage(t *testing.T, selected *repo.Store) {
	t.Helper()
	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
	t.Setenv("AGENTFLOW_SESSION_SECRET", "collaboration-authority-fixture")
	t.Setenv("AGENTFLOW_SCHEDULER_ENABLED", "false")
	t.Setenv("AGENTFLOW_PLATFORM_ADMINS", "")
	primary := cvAStore(t)
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	owner := domain.User{ID: 91231, LoginName: "selected-room-owner"}
	viewer := domain.User{ID: 91232, LoginName: "selected-room-viewer"}
	const projectID, roomID, issueID = "authority-room-project", "authority-shared-room", "authority-shared-issue"
	for _, side := range []struct {
		store       *repo.Store
		label, role string
	}{{primary, "primary", "member"}, {selected, "selected", "viewer"}} {
		sideOwner := owner
		sideOwner.LoginName = side.label + "-room-owner"
		must(side.store.PutUser(sideOwner))
		must(side.store.PutUser(viewer))
		must(side.store.PutProject(domain.Project{ID: projectID, Key: "RMA", Name: side.label + " project", OwnerID: owner.ID,
			Members: []domain.ProjectMember{{UserID: viewer.ID, Role: side.role}}}))
		must(side.store.PutIssue(domain.Issue{ID: issueID, ProjectID: projectID, Title: side.label + " issue", Status: "todo", Kind: "issue"}))
		must(side.store.PutRoom(domain.ChatRoom{ID: roomID, ProjectID: projectID, Name: side.label + " room", CreatedBy: owner.ID}))
		must(side.store.PutSpace(domain.RequirementSpace{ID: roomID, ProjectID: projectID, IssueID: issueID, Summary: side.label + " summary"}))
		must(side.store.PutMessage(domain.ChatMessage{ID: "authority-shared-message", RoomID: roomID, Kind: domain.ChatKindText, Body: side.label + " message"}))
	}
	must(primary.PutRoom(domain.ChatRoom{ID: "authority-primary-only", ProjectID: projectID, Name: "Primary only"}))
	must(primary.PutMessage(domain.ChatMessage{ID: "authority-primary-approval", RoomID: roomID, Kind: domain.ChatKindApproval}))

	storage := ExecutionHTTPStorage{Accounts: selected.UsersRepo, Tokens: selected.TokensRepo, Projects: selected.ProjectsRepo, Issues: selected.IssuesRepo,
		Runs: selected.RunsRepo, Assets: selected.CatalogRepo, Sandboxes: selected.CatalogRepo, Workflows: selected.CatalogRepo}
	newRouter := func(stores ExecutionHTTPStorage, execution *engine.Engine) http.Handler {
		t.Helper()
		router, bg := NewWithNotificationsAndBackground(t.Context(), primary, execution, nil, "", "", notification.New(primary), BackgroundOptions{ExecutionStorage: stores})
		t.Cleanup(bg.Stop)
		return router
	}
	execution := engine.NewWithExecutionRuntime(primary, runtime.NewManager(t.TempDir()), selected.CatalogRepo, selected.CatalogRepo,
		engine.ExecutionConfiguration{Accounts: selected.UsersRepo, Projects: selected.ProjectsRepo, Issues: selected.IssuesRepo},
		engine.ExecutionRuntimeStores{Lifecycle: selected.RunsRepo, Admission: selected.RunsRepo, Artifacts: selected.RunsRepo, Timeline: selected.RunsRepo})
	router := newRouter(storage, execution)
	base := "/api/spaces/" + roomID
	roomURL := "/api/rooms/" + roomID
	view := requestJSONAuthed[spaceView](t, router, owner, http.MethodGet, base, nil, http.StatusOK)
	if view.Title != "selected room" || view.ProjectName != "selected project" || view.Requirement == nil ||
		view.Requirement.Title != "selected issue" || view.PendingApprovals != 0 {
		t.Fatalf("unexpected space view: %+v", view)
	}
	roomView := requestJSONAuthed[domain.ChatRoomView](t, router, owner, http.MethodGet, roomURL, nil, http.StatusOK)
	if len(roomView.Members) != 2 || roomView.Members[0].Name != owner.LoginName || roomView.Members[1].Role != "viewer" {
		t.Fatalf("unexpected selected roster: %+v", roomView.Members)
	}
	requestJSONAuthed[map[string]any](t, router, owner, http.MethodGet, "/api/spaces/authority-primary-only", nil, http.StatusNotFound)
	requestJSONAuthed[map[string]any](t, router, viewer, http.MethodPost, base+"/messages", map[string]any{"body": "blocked"}, http.StatusForbidden)
	messages := requestJSONAuthed[[]domain.ChatMessage](t, router, viewer, http.MethodGet, base+"/messages", nil, http.StatusOK)
	if len(messages) != 1 || messages[0].Body != "selected message" {
		t.Fatalf("unexpected timeline: %+v", messages)
	}
	requestJSONAuthed[spaceView](t, router, owner, http.MethodPatch, base, map[string]any{"title": "Renamed selected room"}, http.StatusOK)
	requestJSONAuthed[domain.ChatMessage](t, router, owner, http.MethodPost, roomURL+"/messages", map[string]any{"body": "Legacy route post"}, http.StatusCreated)
	artifact := requestJSONAuthed[domain.SpaceArtifact](t, router, owner, http.MethodPost, base+"/artifacts",
		map[string]any{"title": "Selected artifact", "kind": "doc", "format": "text", "body": "body", "announce": true}, http.StatusCreated)
	if artifact.ID == "" {
		t.Fatal("selected artifact has no ID")
	}
	if _, err := primary.SpacesRepo.SpaceArtifact(t.Context(), roomID, artifact.ID); !errors.Is(err, spaceartifactstore.ErrNotFound) {
		t.Fatalf("primary artifact lookup: %v", err)
	}
	if _, err := selected.SpacesRepo.SpaceArtifact(t.Context(), roomID, artifact.ID); err != nil {
		t.Fatal(err)
	}
	old, _ := primary.Room(roomID)
	changed, _ := selected.Room(roomID)
	if old.Name != "primary room" || changed.Name != "Renamed selected room" || len(primary.Messages(roomID, 10)) != 2 {
		t.Fatalf("room update crossed stores: primary=%+v selected=%+v", old, changed)
	}
	seen := map[string]bool{}
	for _, message := range selected.Messages(roomID, 10) {
		seen[message.Body] = true
	}
	if !seen["Legacy route post"] || len(seen) != 3 {
		t.Fatalf("selected timeline is missing the post or announcement: %+v", seen)
	}

	mixed := storage
	mixed.Tokens = primary.TokensRepo
	mixedRouter := newRouter(mixed, execution)
	result := requestJSONAuthed[map[string]string](t, mixedRouter, owner, http.MethodGet, base, nil, http.StatusServiceUnavailable)
	if !strings.Contains(result["error"], "会话") {
		t.Fatalf("mixed storage response: %+v", result)
	}

	primaryOwner := owner
	primaryOwner.LoginName = "primary-room-owner"
	primaryRouter := newRouter(ExecutionHTTPStorage{}, engine.New(primary, runtime.NewManager(t.TempDir())))
	requestJSONAuthed[spaceView](t, primaryRouter, primaryOwner, http.MethodGet, base, nil, http.StatusOK)
	for name, stores := range map[string]ExecutionHTTPStorage{
		"assets":    {Assets: selected.CatalogRepo},
		"workflows": {Workflows: selected.CatalogRepo},
		"sandboxes": {Sandboxes: selected.CatalogRepo},
	} {
		t.Run("primary_project_with_external_"+name, func(t *testing.T) {
			router := newRouter(stores, engine.New(primary, runtime.NewManager(t.TempDir())))
			requestJSONAuthed[map[string]string](t, router, primaryOwner, http.MethodGet, base, nil, http.StatusServiceUnavailable)
			requestJSONAuthed[map[string]string](t, router, primaryOwner, http.MethodPost, roomURL+"/messages",
				map[string]any{"body": "mixed catalog must not write"}, http.StatusServiceUnavailable)
		})
	}
	if messages := primary.Messages(roomID, 10); len(messages) != 2 {
		t.Fatalf("mixed catalog wrote into primary room: %+v", messages)
	}
}
