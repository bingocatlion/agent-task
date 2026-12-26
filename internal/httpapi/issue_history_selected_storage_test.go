// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/issuestore"
	"agentflow/internal/repo"
	"agentflow/internal/runstore"

	"github.com/gin-gonic/gin"
)

func TestIssueHistoryUsesSelectedExecutionStores(t *testing.T) {
	testIssueHistorySelectedStores(t, cvAStore(t), cvAStore(t))
}

func TestIssueHistoryUsesSelectedMySQL(t *testing.T) {
	dsn := os.Getenv("AGENTFLOW_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("isolated loopback MySQL fixture required")
	}
	if !loopbackMySQLDSN(dsn) {
		t.Fatal("requirement history acceptance requires a loopback MySQL fixture")
	}
	selected, err := repo.Open(dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(selected.Close)
	testIssueHistorySelectedStores(t, cvAStore(t), selected)
}

func TestIssueHistoryUsesSelectedPostgres(t *testing.T) {
	dsn := os.Getenv("MANTIS_EXECUTION_TEST_POSTGRES_ISSUE_HISTORY_DSN")
	if dsn == "" {
		t.Skip("isolated loopback PostgreSQL fixture required")
	}
	target, err := url.Parse(dsn)
	if err != nil || target.Hostname() != "127.0.0.1" || !strings.HasPrefix(target.Path, "/mantis_test_") || target.Query().Get("sslmode") != "verify-full" {
		t.Fatal("requirement history acceptance requires a loopback PostgreSQL fixture with verified TLS")
	}
	selected, err := repo.OpenPostgresExecution(t.Context(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(selected.Close)
	testIssueHistorySelectedStores(t, cvAStore(t), selected)
}

func testIssueHistorySelectedStores(t *testing.T, primary, selected *repo.Store) {
	t.Helper()
	const (
		issueID   = "history-moved-requirement"
		projectID = "history-selected-project"
		oldScope  = "history-old-project"
		parentID  = "history-selected-parent"
		childID   = "history-selected-child"
	)
	owner := domain.User{ID: 801, LoginName: "requirement-history-reader"}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	book := domain.SOPPlaybook{ID: "selected-book", Name: "Selected project playbook",
		Bindings: []domain.IssueSOPBinding{{WorkflowID: "history-parent-workflow"}, {WorkflowID: "history-queued-workflow"}}}
	must(selected.PutProject(domain.Project{ID: projectID, Name: "Selected project", OwnerID: owner.ID, SOPPlaybooks: []domain.SOPPlaybook{book}}))
	must(selected.PutProject(domain.Project{ID: oldScope, Name: "Previous project", OwnerID: owner.ID + 1}))
	must(primary.PutIssue(domain.Issue{ID: issueID, ProjectID: oldScope, Title: "Shadow issue"}))
	issue := domain.Issue{ID: issueID, ProjectID: projectID, Title: "Selected issue", PlaybookID: book.ID,
		WorkflowID: book.Bindings[0].WorkflowID, SOPBindings: book.Bindings, ConversationSessionID: "selected-history-session"}
	must(selected.PutIssue(issue))
	must(selected.PutAssistantSession(owner.ID, domain.AssistantSession{ID: issue.ConversationSessionID, ProjectID: projectID, IssueID: issueID}))
	queued := domain.WorkflowDefinition{ID: "history-queued-workflow", ProjectID: projectID, Name: "Selected queued workflow",
		Nodes: []domain.WorkflowNode{{ID: "queued", Name: "Selected planned stage", Type: "script"}}}
	must(selected.PutWorkflow(queued))
	frozenChild := domain.WorkflowDefinition{ID: "history-child-workflow", ProjectID: projectID, Name: "Frozen child workflow",
		Nodes: []domain.WorkflowNode{{ID: "child-stage", Name: "Frozen child stage", Type: "script"}}}
	frozenParent := domain.WorkflowDefinition{ID: "history-parent-workflow", ProjectID: projectID, Name: "Frozen parent workflow",
		Nodes: []domain.WorkflowNode{{ID: "later", Name: "Frozen later stage", Type: "script"},
			{ID: "nested", Name: "Frozen nested stage", Type: "sop", SOPWorkflowID: frozenChild.ID}},
		Edges: []domain.WorkflowEdge{{ID: "ordered", Source: "nested", Target: "later"}}}
	must(selected.PutWorkflow(domain.WorkflowDefinition{ID: frozenParent.ID, ProjectID: projectID, Name: "Current definition changed"}))
	epoch := time.Date(2026, time.November, 1, 2, 3, 4, 0, time.UTC)
	putRun := func(store *repo.Store, id, scope string, w domain.WorkflowDefinition, tokens int64, at time.Time) {
		t.Helper()
		must(store.PutRun(domain.Run{ID: id, WorkflowID: w.ID, WorkflowSnapshot: w, Status: "succeeded", CreatedAt: at,
			ExecutionContext: domain.TelemetryContext{IssueID: issueID, ProjectID: scope}, Usage: domain.TokenUsage{TotalTokens: tokens}}))
	}
	must(selected.PutRun(domain.Run{ID: parentID, WorkflowID: frozenParent.ID, WorkflowSnapshot: frozenParent, Status: "running", CreatedAt: epoch,
		ExecutionContext: domain.TelemetryContext{IssueID: issueID, ProjectID: projectID}, Usage: domain.TokenUsage{TotalTokens: 10},
		Nodes: map[string]*domain.NodeRun{"nested": {NodeID: "nested", Status: "running", ChildRunID: childID}, "later": {NodeID: "later", Status: "pending"}}}))
	must(selected.PutRun(domain.Run{ID: childID, WorkflowID: frozenChild.ID, WorkflowSnapshot: frozenChild, Status: "succeeded", CreatedAt: epoch.Add(time.Second),
		ExecutionContext: domain.TelemetryContext{IssueID: issueID, ProjectID: projectID, ParentRunID: parentID, ParentNodeID: "nested"},
		Usage:            domain.TokenUsage{TotalTokens: 3}, Nodes: map[string]*domain.NodeRun{"child-stage": {NodeID: "child-stage", Status: "succeeded"}}}))
	putRun(selected, "history-legacy-run", "", frozenParent, 2, epoch.Add(-time.Hour))
	putRun(selected, "history-previous-run", oldScope, frozenParent, 700, epoch.Add(time.Hour))
	putRun(primary, "history-shadow-run", projectID, frozenParent, 800, epoch.Add(2*time.Hour))
	must(selected.PutRun(domain.Run{ID: "history-personal-workspace", Kind: domain.RunKindWorkspace, Status: "succeeded", CreatedAt: epoch.Add(3 * time.Hour),
		ExecutionContext: domain.TelemetryContext{IssueID: issueID}, Usage: domain.TokenUsage{TotalTokens: 900}}))
	// Current writes stamp project ownership. Preserve an unstamped row as
	// an old database would have stored it to exercise the legacy scope rule.
	unstamped, err := json.Marshal(domain.TelemetryContext{IssueID: issueID})
	must(err)
	for _, id := range []string{"history-legacy-run", "history-personal-workspace"} {
		result := selected.DB.Table("runs").Where("id = ?", id).Update("execution_context", string(unstamped))
		must(result.Error)
		if result.RowsAffected != 1 {
			t.Fatalf("legacy fixture did not update run %s: %d rows", id, result.RowsAffected)
		}
	}
	must(selected.PutTask(domain.Task{ID: "history-selected-task", IssueID: issueID, RunID: parentID, WorkflowID: frozenParent.ID, Status: "running"}))
	must(selected.PutTask(domain.Task{ID: "history-selected-queued", IssueID: issueID, WorkflowID: queued.ID, Status: "queued"}))
	must(selected.PutTask(domain.Task{ID: "history-previous-task", IssueID: issueID, RunID: "history-previous-run", WorkflowID: frozenParent.ID, Status: "running"}))
	must(primary.PutTask(domain.Task{ID: "history-shadow-task", IssueID: issueID, WorkflowID: queued.ID, Status: "queued"}))

	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
	d := &deps{repo: primary, historyStore: selected.AssistantRepo}
	ExecutionHTTPStorage{Projects: selected.ProjectsRepo, Issues: selected.IssuesRepo, Runs: selected.RunsRepo, Workflows: selected.CatalogRepo}.configure(d)
	h := issuesHandlers{deps: d}
	router := gin.New()
	for _, path := range []string{"runs", "requirement", "sops"} {
		router.GET("/api/issues/:id/"+path, h.issue)
	}
	readIssue := func(id, path string, want int) []byte {
		t.Helper()
		request := httptest.NewRequest(http.MethodGet, "/api/issues/"+id+"/"+path, nil)
		request = request.WithContext(context.WithValue(request.Context(), requestUserContextKey{}, domainUserToAuth(owner)))
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, request)
		if rec.Code != want {
			t.Fatalf("%s gave %d, want %d: %s", path, rec.Code, want, rec.Body.String())
		}
		return rec.Body.Bytes()
	}
	read := func(path string, want int) []byte {
		t.Helper()
		return readIssue(issueID, path, want)
	}
	rawRuns := read("runs", http.StatusOK)
	var runs []domain.Run
	must(json.Unmarshal(rawRuns, &runs))
	var ids []string
	for _, run := range runs {
		ids = append(ids, run.ID)
	}
	if !slices.Equal(ids, []string{childID, parentID, "history-legacy-run"}) || strings.Contains(string(rawRuns), "Frozen nested stage") {
		t.Fatalf("unexpected run summaries: %s", rawRuns)
	}
	rawProgress := read("requirement", http.StatusOK)
	var progress domain.RequirementSnapshot
	must(json.Unmarshal(rawProgress, &progress))
	if progress.Issue.Title != issue.Title || progress.Overall.RunCount != 2 || progress.Overall.Tokens != 15 || len(progress.Lanes) != 2 ||
		progress.Conversation == nil || !progress.Conversation.Available {
		t.Fatalf("unexpected requirement progress: %s", rawProgress)
	}
	parent, queuedLane := progress.Lanes[0], progress.Lanes[1]
	if parent.LatestRunID != parentID || parent.LatestTaskID != "history-selected-task" || len(parent.Stages) != 2 ||
		parent.Stages[0].Name != "Frozen nested stage" || parent.Stages[0].ChildRunID != childID || len(parent.Stages[0].Children) != 1 ||
		parent.Stages[0].Children[0].Name != "Frozen child stage" || parent.Stages[1].Name != "Frozen later stage" ||
		queuedLane.LatestTaskID != "history-selected-queued" || len(queuedLane.Stages) != 1 || queuedLane.Stages[0].Name != "Selected planned stage" {
		t.Fatalf("lost selected tasks or frozen workflow order: %s", rawProgress)
	}
	if !strings.Contains(string(read("sops", http.StatusOK)), book.Name) {
		t.Fatal("SOP bindings did not read the selected project")
	}
	d.runHTTP = struct{ runstore.HTTPStore }{selected.RunsRepo}
	read("runs", http.StatusServiceUnavailable)
	read("requirement", http.StatusServiceUnavailable)
	moving := domain.Issue{ID: "history-move-during-read", ProjectID: projectID, Title: "Move while reading history"}
	must(selected.PutIssue(moving))
	d.runHTTP = &issueHistoryMoveAfterRead{HTTPStore: selected.RunsRepo, reader: selected.RunsRepo, move: func() error {
		moving.ProjectID = oldScope
		return selected.PutIssue(moving)
	}}
	if raw := readIssue(moving.ID, "runs", http.StatusConflict); !strings.Contains(string(raw), issuestore.ErrIssueScopeChanged.Error()) {
		t.Fatalf("history did not report the concurrent project move: %s", raw)
	}
	readIssue(moving.ID, "requirement", http.StatusForbidden)
}

type issueHistoryMoveAfterRead struct {
	runstore.HTTPStore
	reader runstore.IssueHistoryReader
	move   func() error
}

func (s *issueHistoryMoveAfterRead) IssueHistoryRuns(ctx context.Context, issueID, projectID string, includeWorkflowGraphs bool) ([]domain.Run, error) {
	runs, err := s.reader.IssueHistoryRuns(ctx, issueID, projectID, includeWorkflowGraphs)
	if err == nil {
		err = s.move()
	}
	return runs, err
}
