// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strings"
	"testing"

	"agentflow/internal/domain"
	"agentflow/internal/engine"
	"agentflow/internal/notification"
	"agentflow/internal/repo"
	"agentflow/internal/runtime"
	"agentflow/internal/workflowstore"
)

func TestSOPSelectionUsesSelectedExecutionStores(t *testing.T) {
	testSOPSelectionUsesSelectedStores(t, cvAStore(t))
}

func TestSOPSelectionUsesSelectedMySQL(t *testing.T) {
	dsn := os.Getenv("AGENTFLOW_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("isolated loopback MySQL fixture required")
	}
	if !loopbackMySQLDSN(dsn) {
		t.Fatal("SOP selection acceptance requires a loopback MySQL fixture")
	}
	selected, err := repo.Open(dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(selected.Close)
	testSOPSelectionUsesSelectedStores(t, selected)
}

func TestSOPSelectionUsesSelectedPostgres(t *testing.T) {
	dsn := os.Getenv("MANTIS_EXECUTION_TEST_POSTGRES_CATALOG_DSN")
	if dsn == "" {
		t.Skip("isolated loopback PostgreSQL fixture required")
	}
	target, err := url.Parse(dsn)
	if err != nil || target.Hostname() != "127.0.0.1" || !strings.HasPrefix(target.Path, "/mantis_test_") || target.Query().Get("sslmode") != "verify-full" {
		t.Fatal("SOP selection acceptance requires a loopback PostgreSQL fixture with verified TLS")
	}
	selected, err := repo.OpenPostgresExecution(t.Context(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(selected.Close)
	testSOPSelectionUsesSelectedStores(t, selected)
}

type sopSelectionWorkflowStore struct {
	workflowstore.Store
	read func(context.Context, string) (domain.WorkflowDefinition, bool, error)
}

func (s sopSelectionWorkflowStore) WorkflowContext(ctx context.Context, id string) (domain.WorkflowDefinition, bool, error) {
	return s.read(ctx, id)
}

func (s sopSelectionWorkflowStore) WorkflowsContext(ctx context.Context) ([]domain.WorkflowDefinition, error) {
	return s.Store.(workflowstore.ContextReader).WorkflowsContext(ctx)
}

func testSOPSelectionUsesSelectedStores(t *testing.T, selected *repo.Store) {
	t.Helper()
	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
	t.Setenv("AGENTFLOW_SESSION_SECRET", "selected-sop-selection-fixture")
	t.Setenv("AGENTFLOW_SCHEDULER_ENABLED", "false")
	t.Setenv("AGENTFLOW_PLATFORM_ADMINS", "")
	primary := cvAStore(t)
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	const (
		projectID = "sop-selection-project"
		foreignID = "sop-selection-foreign"
		issueID   = "sop-selection-issue"
		sopID     = "sop-selection-workflow"
		sharedID  = "sop-selection-shared"
		foreignWF = "sop-selection-moved"
		oldWF     = "sop-selection-primary-only"
	)
	owner := domain.User{ID: 8621, StaffID: 8621, LoginName: "sop-selection-owner"}
	operator := domain.User{ID: 8622, StaffID: 8622, LoginName: "sop-selection-operator"}
	oldUser := domain.User{ID: 8623, StaffID: 8623, LoginName: "sop-selection-old-user"}
	viewer := domain.User{ID: 8624, StaffID: 8624, LoginName: "sop-selection-viewer"}
	for _, user := range []domain.User{owner, operator, viewer} {
		must(selected.PutUser(user))
	}
	must(primary.PutUser(oldUser))
	must(primary.PutProject(domain.Project{ID: projectID, Name: "Primary shadow", OwnerID: oldUser.ID}))
	must(selected.PutProject(domain.Project{ID: projectID, Name: "Selected project", OwnerID: owner.ID, Members: []domain.ProjectMember{
		{UserID: viewer.ID, Role: domain.ProjectRoleViewer},
	}}))
	must(selected.PutProject(domain.Project{ID: foreignID, Name: "Foreign project", OwnerID: oldUser.ID}))
	putWorkflow := func(store *repo.Store, id, project string, shared bool) {
		t.Helper()
		must(store.PutWorkflow(domain.WorkflowDefinition{ID: id, Name: id, ProjectID: project, Shared: shared, AutoSelectSandbox: true}))
	}
	putWorkflow(primary, sopID, foreignID, false)
	putWorkflow(primary, foreignWF, projectID, false)
	putWorkflow(primary, oldWF, projectID, false)
	putWorkflow(selected, sopID, projectID, false)
	putWorkflow(selected, foreignWF, foreignID, false)
	putWorkflow(selected, sharedID, foreignID, true)
	must(primary.PutIssue(domain.Issue{ID: issueID, ProjectID: projectID, Title: "Primary shadow issue", WorkflowID: oldWF}))
	must(selected.PutIssue(domain.Issue{ID: issueID, ProjectID: projectID, Title: "Selected issue", WorkflowID: sharedID}))

	var beforeRead func() error
	catalog := sopSelectionWorkflowStore{Store: selected.CatalogRepo, read: func(ctx context.Context, id string) (domain.WorkflowDefinition, bool, error) {
		if beforeRead != nil {
			if err := beforeRead(); err != nil {
				return domain.WorkflowDefinition{}, false, err
			}
		}
		return selected.WorkflowContext(ctx, id)
	}}
	execution := engine.New(primary, runtime.NewManager(t.TempDir()))
	router, background := NewWithNotificationsAndBackground(t.Context(), primary, execution, nil, "", "", notification.New(primary), BackgroundOptions{
		ExecutionStorage: ExecutionHTTPStorage{
			Accounts: selected.UsersRepo, Projects: selected.ProjectsRepo, Issues: selected.IssuesRepo,
			Workflows: catalog, Assets: selected.CatalogRepo, Runs: selected.RunsRepo,
		},
	})
	t.Cleanup(background.Stop)
	path := "/api/issues/" + issueID + "/sops"
	book := domain.SOPPlaybook{ID: "selected-sop-sequence", Name: "Selected sequence", Default: true, Bindings: []domain.IssueSOPBinding{
		{WorkflowID: sopID, AssigneeUserID: operator.ID},
		{WorkflowID: sharedID, Handoff: []string{"handoff.md"}},
	}}
	putBook := func(value domain.SOPPlaybook, want int) {
		t.Helper()
		requestJSONAuthed[map[string]any](t, router, owner, http.MethodPut, "/api/projects",
			domain.Project{ID: projectID, Name: "Selected project", SOPPlaybooks: []domain.SOPPlaybook{value}}, want)
	}
	issueBindings := func(workflow string, assignee int64) map[string]any {
		return map[string]any{"bindings": []domain.IssueSOPBinding{{WorkflowID: workflow, AssigneeUserID: assignee}}}
	}
	putBook(book, http.StatusOK)
	project, found := selected.Project(projectID)
	if saved, ok := project.Playbook(book.ID); !found || !ok || project.WorkflowID != sopID ||
		len(saved.Bindings) != 2 || saved.Bindings[0].AssigneeUserID != operator.ID {
		t.Fatalf("selected playbook was not saved or normalized: %+v", project)
	}
	if shadow, _ := primary.Project(projectID); len(shadow.SOPPlaybooks) != 0 {
		t.Fatal("project playbook was written to the primary database")
	}
	requestJSONAuthed[map[string]any](t, router, viewer, http.MethodPut, path, issueBindings(sopID, operator.ID), http.StatusForbidden)
	requestJSONAuthed[map[string]any](t, router, owner, http.MethodPost, "/api/issues",
		domain.Issue{ProjectID: projectID, Title: "Invalid primary LOOP", WorkflowID: oldWF}, http.StatusBadRequest)
	requestJSONAuthed[map[string]any](t, router, owner, http.MethodPut, "/api/issues",
		domain.Issue{ID: issueID, ProjectID: projectID, SOPBindings: []domain.IssueSOPBinding{{WorkflowID: foreignWF}}}, http.StatusBadRequest)
	bound := requestJSONAuthed[domain.Issue](t, router, owner, http.MethodPut, path, map[string]any{"playbookId": book.ID}, http.StatusOK)
	if bound.PlaybookID != book.ID || bound.WorkflowID != sopID || bound.SOPBindings != nil {
		t.Fatalf("named playbook was not inherited: %+v", bound)
	}

	for _, rejected := range []domain.IssueSOPBinding{
		{WorkflowID: oldWF}, {WorkflowID: foreignWF}, {WorkflowID: sopID, AssigneeUserID: oldUser.ID},
	} {
		putBook(domain.SOPPlaybook{ID: book.ID, Name: "Rejected sequence", Bindings: []domain.IssueSOPBinding{rejected}}, http.StatusBadRequest)
		requestJSONAuthed[map[string]any](t, router, owner, http.MethodPut, path, issueBindings(rejected.WorkflowID, rejected.AssigneeUserID), http.StatusBadRequest)
	}

	beforeRead = func() error { return errors.New("selected workflow storage unavailable") }
	putBook(book, http.StatusServiceUnavailable)
	out := requestJSONAuthed[map[string]string](t, router, owner, http.MethodPut, path, issueBindings(sopID, operator.ID), http.StatusServiceUnavailable)
	if !strings.Contains(out["error"], "LOOP 目录") {
		t.Fatalf("storage outage lost its response: %+v", out)
	}
	beforeRead = nil
	if current, _ := selected.Issue(issueID); current.PlaybookID != book.ID || current.WorkflowID != sopID || current.SOPBindings != nil {
		t.Fatalf("rejected edit changed the existing binding: %+v", current)
	}

	beforeRead = func() error {
		beforeRead = nil
		_, err := selected.PatchIssue(issueID, func(curr *domain.Issue) error {
			curr.Title = "Edited during workflow lookup"
			return nil
		})
		return err
	}
	override := requestJSONAuthed[domain.Issue](t, router, owner, http.MethodPut, path, issueBindings(sharedID, operator.ID), http.StatusOK)
	if override.Title != "Edited during workflow lookup" || override.WorkflowID != sharedID || len(override.SOPBindings) != 1 {
		t.Fatalf("override replaced a concurrent issue edit: %+v", override)
	}
	beforeRead = func() error {
		beforeRead = nil
		moving, ok := selected.Issue(issueID)
		if !ok {
			return errors.New("expected selected issue")
		}
		moving.ProjectID = foreignID
		return selected.PutIssue(moving)
	}
	requestJSONAuthed[map[string]any](t, router, owner, http.MethodPut, path, issueBindings(sopID, operator.ID), http.StatusConflict)
	latest, _ := selected.Issue(issueID)
	latestIDs := make([]string, 0, len(latest.SOPBindings))
	for _, binding := range latest.SOPBindings {
		latestIDs = append(latestIDs, binding.WorkflowID)
	}
	if latest.ProjectID != foreignID || !slices.Equal(latestIDs, []string{sharedID}) {
		t.Fatalf("stale edit changed the moved issue: %+v", latest)
	}
	if shadow, _ := primary.Issue(issueID); shadow.WorkflowID != oldWF || shadow.Title != "Primary shadow issue" {
		t.Fatalf("primary issue was changed: %+v", shadow)
	}
}
