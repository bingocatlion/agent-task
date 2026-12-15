// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"errors"
	"net/http"
	"slices"
	"strings"
	"testing"

	"agentflow/internal/domain"
	"agentflow/internal/engine"
	"agentflow/internal/issuestore"
	"agentflow/internal/notification"
	"agentflow/internal/repo"
	"agentflow/internal/runtime"
)

func TestProjectArchiveUsesSelectedRunAndIssueScopes(t *testing.T) {
	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
	t.Setenv("AGENTFLOW_SESSION_SECRET", "selected-project-archive-fixture")
	t.Setenv("AGENTFLOW_SCHEDULER_ENABLED", "false")
	t.Setenv("AGENTFLOW_PLATFORM_ADMINS", "")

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
	owner := domain.User{ID: 9201, StaffID: 9201, LoginName: "archive-selected-owner"}
	viewer := domain.User{ID: 9202, StaffID: 9202, LoginName: "archive-selected-viewer"}
	admin := domain.User{ID: 9203, StaffID: 9203, LoginName: "archive-selected-admin", PlatformRole: domain.PlatformRoleAdmin}
	for _, account := range []domain.User{owner, viewer, admin} {
		must(selected.PutUser(account))
	}
	const projectID, foreignID = "archive-selected-project", "archive-foreign-project"
	const legacyIssue = "archive-legacy-issue"
	project := domain.Project{ID: projectID, Name: "Selected project", OwnerID: owner.ID,
		Members: []domain.ProjectMember{{UserID: viewer.ID, Role: domain.ProjectRoleViewer}}}
	must(selected.PutProject(project))
	must(selected.PutProject(domain.Project{ID: foreignID, Name: "Selected foreign project", OwnerID: owner.ID}))
	// The primary project and Runs intentionally disagree with the adapters the
	// routed request uses, including where IDs are present in both stores.
	must(primary.PutProject(domain.Project{ID: projectID, Name: "Primary project", OwnerID: viewer.ID}))
	must(primary.PutProject(domain.Project{ID: foreignID, Name: "Primary foreign project", OwnerID: viewer.ID}))
	must(primary.PutIssue(domain.Issue{ID: legacyIssue, ProjectID: foreignID, Title: "Primary issue"}))
	makeRun := func(id, status, project, issue, purpose string) domain.Run {
		return domain.Run{ID: id, Status: status,
			ExecutionContext: domain.TelemetryContext{ProjectID: project, IssueID: issue, Purpose: purpose}}
	}
	explicit := makeRun("archive-explicit", "waiting", projectID, "", "")
	must(selected.PutRun(explicit))
	must(primary.PutRun(makeRun(explicit.ID, "succeeded", foreignID, "", "")))
	must(primary.PutRun(makeRun("archive-shadowed", "waiting", projectID, "", "")))
	must(selected.PutRun(makeRun("archive-shadowed", "succeeded", projectID, "", "")))
	must(selected.PutRun(makeRun("archive-foreign", "waiting", foreignID, legacyIssue, "")))
	must(selected.PutRun(makeRun("archive-replay", "waiting", projectID, legacyIssue, domain.RunPurposeEvolutionReplay)))
	must(selected.PutRun(makeRun("archive-terminal-legacy", "failed", "", "terminal-issue-never-query", "")))

	var issueReads [][]string
	var scopeReadError error
	issues := selectedRunListIssueStore{ContentStore: selected.IssuesRepo, read: func(ids []string) (map[string]string, error) {
		issueReads = append(issueReads, slices.Clone(ids))
		if scopeReadError != nil {
			return nil, scopeReadError
		}
		return selected.IssueProjectIDs(ids)
	}}
	newRouter := func(issues issuestore.ContentStore) http.Handler {
		t.Helper()
		execution := engine.New(primary, runtime.NewManager(t.TempDir()))
		router, background := NewWithNotificationsAndBackground(t.Context(), primary, execution, nil, "", "", notification.New(primary), BackgroundOptions{
			ExecutionStorage: ExecutionHTTPStorage{
				Runs: selected.RunsRepo, Projects: selected.ProjectsRepo, Accounts: selected.UsersRepo,
				Issues: issues, Schedules: selected.CatalogRepo,
			},
		})
		t.Cleanup(background.Stop)
		return router
	}
	router := newRouter(issues)
	path := "/api/projects/" + projectID
	blocked := func(want string) {
		t.Helper()
		body := requestJSONAuthed[map[string]string](t, router, owner, http.MethodDelete, path, nil, http.StatusConflict)
		if !strings.Contains(body["error"], want) {
			t.Fatalf("archive conflict = %q, want %q", body["error"], want)
		}
		project, found := selected.Project(projectID)
		if !found || project.ArchivedAt != nil {
			t.Fatal("a blocked archive changed the selected project")
		}
	}

	requestJSONAuthed[map[string]string](t, router, viewer, http.MethodDelete, path, nil, http.StatusForbidden)
	blocked("1 个未结束的运行")
	if len(issueReads) != 0 {
		t.Fatalf("explicit, foreign or terminal scope caused issue reads: %v", issueReads)
	}
	explicit.Status = "succeeded"
	must(selected.PutRun(explicit))

	legacy := []domain.Run{
		makeRun("archive-legacy-first", "waiting", "", legacyIssue, ""),
		makeRun("archive-legacy-second", "waiting", "", legacyIssue, ""),
	}
	// Seed the history first. New work normally pins its project from the issue
	// during admission, while old unstamped runs need read-time resolution.
	for _, run := range legacy {
		must(selected.PutRun(run))
	}
	must(selected.PutIssue(domain.Issue{ID: legacyIssue, ProjectID: projectID, Title: "Selected issue"}))
	for _, run := range legacy {
		header, err := selected.RunHeader(run.ID)
		if err != nil || header.ExecutionContext.ProjectID != "" || header.ExecutionContext.IssueID != legacyIssue {
			t.Fatalf("legacy fixture was already stamped: %+v, %v", header.ExecutionContext, err)
		}
	}
	blocked("2 个未结束的运行")
	if len(issueReads) != 1 || !slices.Equal(issueReads[0], []string{legacyIssue}) {
		t.Fatalf("legacy scope was not resolved in one deduplicated read: %v", issueReads)
	}

	scopeReadError = errors.New("fixture issue scope backend unavailable")
	blocked("运行记录无法读取")
	scopeReadError = nil

	// The same Run adapter must defer to the Issue adapter selected for this
	// router, even though its own database resolves the issue differently.
	otherRouter := newRouter(primary.IssuesRepo)
	archived := requestJSONAuthed[domain.Project](t, otherRouter, admin, http.MethodDelete, path, nil, http.StatusOK)
	if archived.ArchivedAt == nil || archived.ArchivedBy != admin.ID {
		t.Fatal("archive ignored the independent Issue adapter or admin authority")
	}
	restored := requestJSONAuthed[domain.Project](t, router, admin, http.MethodPost, path+"/restore", nil, http.StatusOK)
	if restored.ArchivedAt != nil {
		t.Fatal("admin restore did not clear the selected archive")
	}

	for _, run := range legacy {
		run.Status = "cancelled"
		must(selected.PutRun(run))
	}
	job := domain.ScheduleJob{ID: "archive-selected-job", Name: "选定定时任务", Enabled: true, ProjectID: projectID, Cron: "0 9 * * *"}
	must(selected.PutScheduleJob(job))
	blocked("启用中的定时任务「选定定时任务」")
	job.Enabled = false
	must(selected.PutScheduleJob(job))

	archived = requestJSONAuthed[domain.Project](t, router, owner, http.MethodDelete, path, nil, http.StatusOK)
	primaryProject, found := primary.Project(projectID)
	shadow, shadowFound := primary.Run("archive-shadowed")
	if archived.Name != project.Name || archived.ArchivedAt == nil || archived.ArchivedBy != owner.ID ||
		!found || primaryProject.ArchivedAt != nil || !shadowFound || shadow.Status != "waiting" {
		t.Fatal("the archive did not use the selected project and ignore the primary Run with a reused ID")
	}
}
