// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"agentflow/internal/domain"
	"agentflow/internal/engine"
	"agentflow/internal/issuestore"
	"agentflow/internal/notification"
	"agentflow/internal/repo"
	"agentflow/internal/runtime"
	"agentflow/internal/tracker"
)

func TestTrackerPublishUsesSelectedExecutionStores(t *testing.T) {
	testTrackerPublishUsesSelectedExecutionStores(t, cvAStore(t))
}

func TestMySQLTrackerPublishUsesSelectedExecutionStores(t *testing.T) {
	testTrackerPublishUsesSelectedExecutionStores(t, openSelectedMySQLFixture(t))
}

func TestPostgresTrackerPublishUsesSelectedExecutionStores(t *testing.T) {
	testTrackerPublishUsesSelectedExecutionStores(t, openSelectedPostgresFixture(t))
}

func testTrackerPublishUsesSelectedExecutionStores(t *testing.T, selected *repo.Store) {
	t.Helper()
	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
	t.Setenv("AGENTFLOW_PLATFORM_ADMINS", "")
	t.Setenv("AGENTFLOW_SCHEDULER_ENABLED", "false")
	t.Setenv("AGENTFLOW_SESSION_SECRET", "tracker-publish-fixture")

	primary := cvAStore(t)
	owner := domain.User{ID: 731801, LoginName: "tracker-publish-owner"}
	viewer := domain.User{ID: 731802, LoginName: "tracker-publish-viewer"}
	controlOwner := domain.User{ID: 731803, LoginName: "tracker-control-owner"}
	const projectID = "tracker-publish-project"
	const controlID = "tracker-control-project"
	const repoID = "tracker-publish-repo"
	const localID = "issue-publish-local"
	const historyID = "issue-publish-history"
	const collisionID = "issue-publish-collision"
	const declinedID = "issue-publish-stale"
	const revokedID = "issue-publish-revoked"
	const carriedImage = "tracked-image"
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(primary.PutUser(controlOwner))
	must(primary.PutProject(domain.Project{ID: controlID, Name: "Control", OwnerID: controlOwner.ID}))
	must(primary.PutIssue(domain.Issue{ID: localID, ProjectID: controlID, Title: "Control draft"}))
	must(selected.PutUser(owner))
	must(selected.PutUser(viewer))
	putProject := func(ownerID int64) error {
		return selected.PutProject(domain.Project{
			ID: projectID, Name: "Selected", OwnerID: ownerID,
			TAPDWorkspaceID: "81", TAPDIterationID: "iteration-5",
		})
	}
	must(putProject(owner.ID))
	project, _ := selected.Project(projectID)
	project.Members = []domain.ProjectMember{{UserID: viewer.ID, Role: "viewer"}}
	must(selected.PutProject(project))
	must(selected.PutRepository(domain.Repository{
		ID: repoID, Name: "Selected repository", ProjectID: projectID, Provider: "gongfeng",
		GongfengProjectID: "selected/tracker", WebURL: "https://git.example.test/selected/tracker", DefaultBranch: "main",
	}))
	must(selected.CreateIssueWithImages(domain.Issue{ID: localID, ProjectID: projectID, Title: "Selected TAPD draft"}, []issuestore.Image{
		{ID: carriedImage, Name: "history.txt", MediaType: "text/plain", Data: []byte("selected image fixture")},
	}))
	must(selected.CreateIssueWithImages(domain.Issue{ID: historyID, ProjectID: projectID, Title: "Draft with a prior Run"}, []issuestore.Image{
		{ID: carriedImage, Name: "keep.txt", MediaType: "text/plain", Data: []byte("linked execution evidence")},
	}))
	must(selected.PutRun(domain.Run{ID: "tracker-prior-run", Status: "succeeded",
		ExecutionContext: domain.TelemetryContext{ProjectID: projectID, IssueID: historyID}}))
	must(selected.PutProject(domain.Project{ID: controlID, Name: "Foreign project", OwnerID: owner.ID}))
	must(selected.PutIssue(domain.Issue{ID: "tapd-731816", ProjectID: controlID, Title: "Existing foreign association", Source: "tapd",
		ExternalRef: &domain.ExternalRef{Source: "tapd", ExternalID: "731816"}}))
	must(selected.PutIssue(domain.Issue{ID: collisionID, ProjectID: projectID, Title: "Conflicting provider identifier"}))
	must(selected.PutIssue(domain.Issue{ID: declinedID, ProjectID: projectID, Title: "Edited during publication"}))
	must(selected.PutIssue(domain.Issue{ID: revokedID, ProjectID: projectID, Title: "Writer revoked during publication"}))

	var primaryCalls, published atomic.Int32
	control := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		primaryCalls.Add(1)
		http.Error(w, "control endpoint", http.StatusForbidden)
	}))
	t.Cleanup(control.Close)
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer selected-tracker-fixture" {
			t.Error("provider did not receive the selected project's credential")
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		var request struct {
			ID     int64  `json:"id"`
			Method string `json:"method"`
			Params struct {
				Name      string `json:"name"`
				Arguments struct {
					ProjectID string `json:"project_id"`
					Title     string `json:"title"`
					ToolName  string `json:"tool_name"`
					ToolArgs  struct {
						Workspace string `json:"workspace_id"`
						Iteration string `json:"iteration_id"`
						Name      string `json:"name"`
					} `json:"tool_args"`
				} `json:"arguments"`
			} `json:"params"`
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Errorf("provider request: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch request.Method {
		case "initialize":
			fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%d,"result":{"protocolVersion":"2024-11-05","capabilities":{},"serverInfo":{"name":"tracker-fixture","version":"1"}}}`, request.ID)
		case "notifications/initialized":
			w.WriteHeader(http.StatusAccepted)
		case "tools/call":
			published.Add(1)
			args := request.Params.Arguments
			var record string
			switch request.Params.Name {
			case "proxy_execute_tool":
				if args.ToolName != "stories_create" || args.ToolArgs.Workspace != "81" || args.ToolArgs.Iteration != "iteration-5" {
					t.Errorf("TAPD request used the wrong selected workspace: %+v", args)
				}
				switch args.ToolArgs.Name {
				case "Selected TAPD draft":
					record = `{"Story":{"id":"731811","name":"Selected TAPD draft","status":"open"}}`
				case "Draft with a prior Run":
					record = `{"id":"731815","status":"open"}`
				case "Conflicting provider identifier":
					record = `{"id":"731816","status":"open"}`
				case "Edited during publication":
					_, err := selected.PatchIssue(declinedID, func(current *domain.Issue) error {
						current.Title = "Concurrent edit"
						return nil
					})
					if err != nil {
						t.Error(err)
					}
					record = `{"data":{"Story":{"id":"731812","status":"open"}}}`
				case "Writer revoked during publication":
					if err := putProject(viewer.ID); err != nil {
						t.Error(err)
					}
					record = `{"id":"731813","status":"open"}`
				default:
					t.Errorf("unexpected TAPD title %q", args.ToolArgs.Name)
				}
			case "create_issue":
				if args.ProjectID != "selected/tracker" || args.Title != "Selected Gongfeng issue" {
					t.Errorf("Gongfeng request used the wrong repository or title: %+v", args)
				}
				record = `{"id":731814,"iid":9,"title":"Selected Gongfeng issue","state":"opened"}`
			default:
				t.Errorf("unexpected tool: %s", request.Params.Name)
			}
			fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%d,"result":{"content":[{"type":"text","text":%q}]}}`, request.ID, record)
		default:
			t.Errorf("unexpected MCP method: %s", request.Method)
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	t.Cleanup(provider.Close)
	for _, kind := range []string{"tapd", "gongfeng"} {
		must(selected.PutMCPServer(domain.MCPServerDefinition{
			ID: "tracker-publish-" + kind, ProjectID: projectID, Scope: "project", Transport: "http",
			Name: kind, MarketID: kind, URL: provider.URL, Headers: map[string]string{"Authorization": "Bearer selected-tracker-fixture"},
		}))
	}
	must(primary.PutSyncConfig(domain.SyncConfig{TAPDMCPURL: control.URL, GongfengMCPURL: control.URL}))
	execution := engine.New(primary, runtime.NewManager(t.TempDir()))
	router, background := NewWithNotificationsAndBackground(t.Context(), primary, execution, tracker.NewService(), "", "", notification.New(primary), BackgroundOptions{
		ExecutionStorage: ExecutionHTTPStorage{
			Accounts: selected.UsersRepo, Projects: selected.ProjectsRepo, Issues: selected.IssuesRepo,
			Workflows: selected.CatalogRepo, Assets: selected.CatalogRepo, Runs: selected.RunsRepo, Repositories: selected.CatalogRepo,
		},
	})
	t.Cleanup(background.Stop)

	sync := func(user domain.User, issueID string, status int) domain.Issue {
		t.Helper()
		return requestJSONAuthed[domain.Issue](t, router, user, http.MethodPost, "/api/sync/create",
			map[string]string{"issueId": issueID, "target": "tapd"}, status)
	}
	sync(viewer, localID, http.StatusForbidden)
	if published.Load() != 0 || primaryCalls.Load() != 0 {
		t.Fatal("read-only request called an external provider")
	}
	tapd := sync(owner, localID, http.StatusOK)
	if tapd.ID != "tapd-731811" || tapd.ProjectID != projectID || tapd.Title != "Selected TAPD draft" {
		t.Fatalf("external association did not use the selected draft: %+v", tapd)
	}
	image, err := selected.IssueImage(tapd.ID, carriedImage)
	if err != nil || string(image.Data) != "selected image fixture" {
		t.Fatalf("published issue lost its draft image: %v %v", image, err)
	}
	if _, found := selected.Issue(localID); found {
		t.Fatal("the selected draft without execution history was not relocated")
	}
	if before, found := primary.Issue(localID); !found || before.Title != "Control draft" || before.ExternalRef != nil {
		t.Fatalf("publishing changed the primary draft: %+v", before)
	}
	withHistory := sync(owner, historyID, http.StatusOK)
	if withHistory.ID != "tapd-731815" {
		t.Fatalf("published work item with execution history: %+v", withHistory)
	}
	for _, id := range []string{historyID, withHistory.ID} {
		image, err := selected.IssueImage(id, carriedImage)
		if err != nil || string(image.Data) != "linked execution evidence" {
			t.Fatalf("image history missing for %s: %v %v", id, image, err)
		}
	}
	if run, found := selected.Run("tracker-prior-run"); !found || run.ExecutionContext.IssueID != historyID {
		t.Fatalf("publishing changed the execution reference: %+v", run.ExecutionContext)
	}
	sync(owner, collisionID, http.StatusConflict)
	if foreign, found := selected.Issue("tapd-731816"); !found || foreign.ProjectID != controlID || foreign.Title != "Existing foreign association" {
		t.Fatalf("provider identifier collision changed the other project: %+v", foreign)
	}
	if _, found := selected.Issue(collisionID); !found {
		t.Fatal("failed publication erased the local draft")
	}
	gongfeng := requestJSONAuthed[domain.Issue](t, router, owner, http.MethodPost, "/api/issues", map[string]string{
		"projectId": projectID, "repositoryId": repoID, "title": "Selected Gongfeng issue", "syncTarget": "gongfeng",
	}, http.StatusOK)
	if gongfeng.ID != "gf-"+repoID+"-9" || len(gongfeng.Operations) != 1 || gongfeng.Operations[0].ActorUserID != owner.ID {
		t.Fatalf("external creation did not persist the association and audit together: %+v", gongfeng)
	}
	sync(owner, declinedID, http.StatusConflict)
	if edited, found := selected.Issue(declinedID); !found || edited.Title != "Concurrent edit" {
		t.Fatalf("late provider reply changed the edited draft: %+v", edited)
	}
	sync(owner, revokedID, http.StatusForbidden)
	for _, id := range []string{"tapd-731812", "tapd-731813"} {
		if _, found := selected.Issue(id); found {
			t.Fatalf("late provider reply recorded an unauthorized association: %s", id)
		}
	}
	if primaryCalls.Load() != 0 || published.Load() != 6 {
		t.Fatalf("external calls escaped selected authority: primary=%d selected=%d", primaryCalls.Load(), published.Load())
	}
}
