// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/engine"
	"agentflow/internal/notification"
	"agentflow/internal/preview"
	"agentflow/internal/repo"
	"agentflow/internal/runtime"
)

func TestPreviewRoutesUseSelectedRunAndPreviewStores(t *testing.T) {
	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
	t.Setenv("AGENTFLOW_PLATFORM_ADMINS", "")
	t.Setenv("AGENTFLOW_SESSION_SECRET", "selected-preview-api-fixture")
	t.Setenv("AGENTFLOW_SCHEDULER_ENABLED", "false")

	open := func() *repo.Store {
		t.Helper()
		store, err := repo.OpenTest()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(store.Close)
		return store
	}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	primary, selected := open(), open()
	user := func(login string, staff int) domain.User {
		t.Helper()
		must(selected.PutUser(domain.User{LoginName: login, StaffID: staff}))
		user, ok := selected.UserByLoginName(login)
		if !ok || user.ID <= 0 || domain.IsPlatformAdmin(user) {
			t.Fatalf("fixture account %q must be a persisted non-admin", login)
		}
		return user
	}
	owner, viewer, outsider := user("preview-owner", 8201), user("preview-viewer", 8202), user("preview-outsider", 8203)
	const projectID, foreignProject = "preview-selected-project", "preview-foreign-project"
	must(selected.PutProject(domain.Project{ID: projectID, Name: "Selected", Key: "PS", OwnerID: owner.ID,
		Members: []domain.ProjectMember{{UserID: viewer.ID, Role: domain.ProjectRoleViewer}}}))
	must(selected.PutProject(domain.Project{ID: foreignProject, Name: "Foreign", Key: "PF", OwnerID: outsider.ID}))

	// Run admission pins the project when the Run is first written.
	archive, _ := seedPreviewDownloadArchive(t, selected,
		domain.TelemetryContext{ProjectID: projectID, ResponsibleUserID: owner.ID})
	runID := archive.RunID
	scope, found, err := selected.RunAccess(runID)
	if err != nil || !found || scope.ProjectID != projectID || scope.ResponsibleUserID != owner.ID || scope.PersonalWorkspace {
		t.Fatalf("unexpected selected Run authorization projection: %+v, found=%t: %v", scope, found, err)
	}
	membership, found, err := selected.ProjectMembership(projectID)
	if err != nil || !found || membership.OwnerID != owner.ID || !membership.HasMember(viewer.ID) ||
		membership.HasWritableMember(viewer.ID) || membership.HasMember(outsider.ID) {
		t.Fatalf("selected project fixture has invalid access: found=%t: %v", found, err)
	}
	other := archive
	other.ID, other.RunID = "other-selected-preview", "other-selected-run"
	must(selected.PutRun(domain.Run{ID: other.RunID, Status: "succeeded", ExecutionContext: domain.TelemetryContext{ProjectID: foreignProject}}))
	must(selected.PutPreview(other))

	orphan := archive
	orphan.ID, orphan.RunID = "primary-only-preview", "primary-only-run"
	must(primary.PutRun(domain.Run{ID: orphan.RunID, Status: "succeeded", ExecutionContext: domain.TelemetryContext{ProjectID: projectID}}))
	must(selected.PutPreview(orphan))

	e := engine.NewWithExecutionRuntime(primary, runtime.NewManager(t.TempDir()), nil, nil, engine.ExecutionConfiguration{},
		engine.ExecutionRuntimeStores{Lifecycle: selected.RunsRepo, Timeline: selected.RunsRepo})
	e.SetPreview(preview.NewService(preview.Repositories{Store: selected.PreviewsRepo, RunReader: selected.RunsRepo}, nil,
		preview.Config{PublicScheme: "http", SessionTTL: time.Hour}))
	ctx, cancel := context.WithCancel(t.Context())
	handler, bg := NewWithNotificationsAndBackground(ctx, primary, e, nil, "", "", notification.New(primary), BackgroundOptions{
		ExecutionStorage: ExecutionHTTPStorage{Runs: selected.RunsRepo, Projects: selected.ProjectsRepo, Accounts: selected.UsersRepo},
	})
	t.Cleanup(func() {
		cancel()
		bg.Stop()
	})
	path := "/api/runs/" + archive.RunID + "/preview"
	read := requestJSONAuthed[domain.RunPreview](t, handler, viewer, http.MethodGet, path, nil, http.StatusOK)
	if read.ID != archive.ID || read.RunID != archive.RunID {
		t.Fatalf("preview metadata = %+v", read)
	}
	requestJSONAuthed[map[string]string](t, handler, outsider, http.MethodGet, path, nil, http.StatusForbidden)
	requestJSONAuthed[map[string]string](t, handler, outsider, http.MethodGet, path+"/download", nil, http.StatusForbidden)
	requestJSONAuthed[map[string]string](t, handler, owner, http.MethodGet, "/api/runs/"+orphan.RunID+"/preview", nil, http.StatusNotFound)
	requestJSONAuthed[map[string]string](t, handler, owner, http.MethodDelete, "/api/runs/"+orphan.RunID+"/preview", nil, http.StatusNotFound)
	if _, exists := selected.PreviewByRun(orphan.RunID); !exists {
		t.Fatal("a Run that exists only on the primary store authorized deletion")
	}

	download := httptest.NewRecorder()
	handler.ServeHTTP(download, authedRequest(t, httptest.NewRequest(http.MethodGet, path+"/download", nil), viewer))
	if download.Code != http.StatusOK || download.Header().Get("Content-Type") != "application/zip" ||
		!bytes.HasPrefix(download.Body.Bytes(), []byte("PK\x03\x04")) {
		t.Fatalf("selected preview ZIP: %d %s", download.Code, download.Header().Get("Content-Type"))
	}

	mainSession := requestJSONAuthed[domain.PreviewSession](t, handler, viewer, http.MethodPost, path+"/session", map[string]string{}, http.StatusOK)
	otherPath := "/api/runs/" + other.RunID + "/preview/session"
	foreignSession := requestJSONAuthed[domain.PreviewSession](t, handler, outsider, http.MethodPost, otherPath, map[string]string{}, http.StatusOK)
	if mainSession.ID == "" || mainSession.PreviewID != archive.ID || foreignSession.ID == "" || foreignSession.PreviewID != other.ID {
		t.Fatalf("wrong selected preview sessions: %q / %q", mainSession.PreviewID, foreignSession.PreviewID)
	}
	requestJSONAuthed[map[string]bool](t, handler, viewer, http.MethodDelete, path+"/session/"+foreignSession.ID, nil, http.StatusOK)
	loaded, exists := selected.PreviewSession(foreignSession.ID)
	if !exists || !loaded.RevokedAt.IsZero() {
		t.Fatal("a session for another Run was revoked")
	}
	requestJSONAuthed[map[string]bool](t, handler, viewer, http.MethodDelete, path+"/session/"+mainSession.ID, nil, http.StatusOK)
	requestJSONAuthed[map[string]bool](t, handler, viewer, http.MethodDelete, path+"/session/"+mainSession.ID, nil, http.StatusOK)
	loaded, exists = selected.PreviewSession(mainSession.ID)
	if !exists || loaded.RevokedAt.IsZero() {
		t.Fatal("the selected preview session was not revoked")
	}
	if _, exists := primary.PreviewSession(mainSession.ID); exists {
		t.Fatal("the primary store received a selected preview session")
	}

	// The primary store may independently use the same Run and Preview IDs.
	// Its conflicting scope and backend must not affect the selected API.
	must(primary.PutRun(domain.Run{ID: runID, Status: "succeeded", ExecutionContext: domain.TelemetryContext{ProjectID: foreignProject}}))
	primaryPreview := archive
	primaryPreview.BackendURL = "https://primary.example.test"
	must(primary.PutPreview(primaryPreview))
	const chosenBackend = "https://selected.example.test"
	input := map[string]string{"backendUrl": chosenBackend}
	requestJSONAuthed[map[string]string](t, handler, viewer, http.MethodPut, path+"/backend", input, http.StatusForbidden)
	updated := requestJSONAuthed[struct{ Preview domain.RunPreview }](t, handler, owner, http.MethodPut, path+"/backend", input, http.StatusOK)
	if updated.Preview.BackendURL != chosenBackend {
		t.Fatalf("wrong backend update response: %q", updated.Preview.BackendURL)
	}
	stored, _ := selected.PreviewByRun(runID)
	unrelated, _ := primary.PreviewByRun(runID)
	if stored.BackendURL != chosenBackend || unrelated.BackendURL != primaryPreview.BackendURL {
		t.Fatalf("backend update escaped its adapter: %s / %s", stored.BackendURL, unrelated.BackendURL)
	}

	requestJSONAuthed[map[string]string](t, handler, viewer, http.MethodDelete, path, nil, http.StatusForbidden)
	requestJSONAuthed[map[string]bool](t, handler, owner, http.MethodDelete, path, nil, http.StatusOK)
	if _, exists := selected.PreviewByRun(runID); exists {
		t.Fatal("the selected preview survived deletion")
	}
	if _, exists := primary.PreviewByRun(runID); !exists {
		t.Fatal("the primary preview was deleted")
	}
	primaryRun, _ := primary.Run(runID)
	if len(primaryRun.Events) != 0 {
		t.Fatal("preview actions recorded events on the primary Run")
	}
	selectedRun, _ := selected.Run(runID)
	if len(selectedRun.Events) == 0 || selectedRun.Events[len(selectedRun.Events)-1].Type != "preview.deleted" {
		t.Fatal("the selected Run did not record the preview deletion event")
	}
}
