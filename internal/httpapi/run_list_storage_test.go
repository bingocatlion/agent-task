// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/engine"
	"agentflow/internal/issuestore"
	"agentflow/internal/notification"
	"agentflow/internal/repo"
	"agentflow/internal/runstore"
	"agentflow/internal/runtime"

	"gorm.io/gorm"
)

type selectedRunListReader struct {
	runstore.HTTPStore
	read func(domain.AnalyticsFilter, string) ([]domain.Run, error)
}

func (s selectedRunListReader) RunSummariesFor(filter domain.AnalyticsFilter, issueID string) ([]domain.Run, error) {
	return s.read(filter, issueID)
}

type selectedRunListIssueStore struct {
	issuestore.ContentStore
	read func([]string) (map[string]string, error)
}

func (s selectedRunListIssueStore) IssueProjectIDs(ids []string) (map[string]string, error) {
	return s.read(ids)
}

func TestRunListUsesSelectedStorageAndLegacyScope(t *testing.T) {
	testRunListUsesSelectedStorageAndLegacyScope(t, nil)
}

func TestRunListUsesSelectedMySQLAndLegacyScope(t *testing.T) {
	testRunListUsesSelectedStorageAndLegacyScope(t, openSelectedMySQLFixture(t))
}

func testRunListUsesSelectedStorageAndLegacyScope(t *testing.T, mysql *repo.Store) {
	t.Helper()
	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
	t.Setenv("AGENTFLOW_SESSION_SECRET", "run-list-storage-fixture")
	t.Setenv("AGENTFLOW_SCHEDULER_ENABLED", "false")
	t.Setenv("AGENTFLOW_PLATFORM_ADMINS", "")
	store, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	user := domain.User{ID: 981, LoginName: "run-list-member"}
	other := domain.User{ID: 982, LoginName: "run-list-other"}
	for _, account := range []domain.User{user, other} {
		if err := store.PutUser(account); err != nil {
			t.Fatal(err)
		}
	}
	selectedStore := store
	if mysql != nil {
		selectedStore = mysql
	}
	const allowed, foreign = "visible-run-project", "foreign-run-project"
	for _, project := range []domain.Project{
		{ID: allowed, Name: "Visible", OwnerID: other.ID, Members: []domain.ProjectMember{{UserID: user.ID, Role: domain.ProjectRoleViewer}}},
		{ID: foreign, Name: "Foreign", OwnerID: other.ID},
	} {
		if err := selectedStore.PutProject(project); err != nil {
			t.Fatal(err)
		}
	}
	makeRun := func(id, stamp, issue, kind string, owner int64) domain.Run {
		return domain.Run{ID: id, Kind: kind, Status: "succeeded", CreatedAt: time.Now().UTC(),
			ExecutionContext: domain.TelemetryContext{ProjectID: stamp, IssueID: issue, ResponsibleUserID: owner}}
	}
	if err := store.PutRun(makeRun("sql-only-run", allowed, "", "", user.ID)); err != nil {
		t.Fatal(err)
	}
	stamped := makeRun("stamped-visible", allowed, "skip-stamped-link", "", other.ID)
	stamped.Nodes = map[string]*domain.NodeRun{"step": {NodeID: "step", Status: "succeeded", Output: "detail-only-node-output"}}
	candidates := []domain.Run{
		makeRun("stamped-foreign", foreign, "visible-issue", "", user.ID),
		makeRun("legacy-visible-first", "", "visible-issue", "", other.ID),
		makeRun("legacy-foreign", "", "foreign-issue", "", user.ID),
		stamped,
		makeRun("legacy-visible-second", "", "visible-issue", "", other.ID),
		makeRun("personal-owner", "", "skip-personal-link", domain.RunKindWorkspace, user.ID),
		makeRun("personal-other", "", "skip-personal-link", domain.RunKindWorkspace, other.ID),
		makeRun("issue-less-owner", "", "", "", user.ID),
		makeRun("issue-less-other", "", "", "", other.ID),
		makeRun("legacy-missing-owner", "", "missing-issue", "", user.ID),
		makeRun("legacy-missing-other", "", "missing-issue", "", other.ID),
	}
	for index := range candidates {
		candidates[index].CreatedAt = stamped.CreatedAt.Add(-time.Duration(index) * time.Second)
	}
	var filters []domain.AnalyticsFilter
	var issueBatches [][]string
	issueReadFailed := false
	var selected runstore.HTTPStore = selectedRunListReader{HTTPStore: store.RunsRepo, read: func(filter domain.AnalyticsFilter, issueID string) ([]domain.Run, error) {
		if issueID != "" {
			t.Fatalf("list passed an issue filter %q", issueID)
		}
		filters = append(filters, filter)
		if filter.ProjectID == "empty-project" {
			return nil, nil
		}
		return candidates, nil
	}}
	var issues issuestore.ContentStore = selectedRunListIssueStore{ContentStore: store.IssuesRepo, read: func(ids []string) (map[string]string, error) {
		issueBatches = append(issueBatches, slices.Clone(ids))
		if issueReadFailed {
			return nil, errors.New("fixture issue reader unavailable")
		}
		return map[string]string{"visible-issue": allowed, "foreign-issue": foreign}, nil
	}}
	const payloadOnlyRun = "legacy-payload-owner"
	if mysql != nil {
		selected, issues = mysql.RunsRepo, mysql.IssuesRepo
		for _, issue := range []domain.Issue{
			{ID: "visible-issue", ProjectID: allowed},
			{ID: "foreign-issue", ProjectID: foreign},
			{ID: "skip-stamped-link", ProjectID: foreign},
			{ID: "payload-only-issue", ProjectID: allowed},
			{ID: "foreign-payload-only-issue", ProjectID: foreign},
		} {
			issue.Title = issue.ID
			if err := mysql.PutIssue(issue); err != nil {
				t.Fatal(err)
			}
		}
		// Previous schemas could retain the issue's project only in its payload.
		legacyIssues := mysql.DB.Table("issues").Where("id IN ?", []string{"payload-only-issue", "foreign-payload-only-issue"}).
			Update("project_id", "")
		if legacyIssues.Error != nil || legacyIssues.RowsAffected != 2 {
			t.Fatalf("seed payload-only issue ownership: updated %d rows, error %v", legacyIssues.RowsAffected, legacyIssues.Error)
		}
		payloadRun := makeRun(payloadOnlyRun, "", "payload-only-issue", "", other.ID)
		payloadRun.CreatedAt = stamped.CreatedAt.Add(-time.Minute)
		foreignPayloadRun := makeRun("legacy-foreign-payload-owner", "", "foreign-payload-only-issue", "", user.ID)
		foreignPayloadRun.CreatedAt = payloadRun.CreatedAt.Add(time.Second)
		candidates = append(candidates, foreignPayloadRun, payloadRun)
		for i := len(candidates) - 1; i >= 0; i-- {
			if err := mysql.PutRun(candidates[i]); err != nil {
				t.Fatal(err)
			}
		}
	}
	newRouter := func(runs runstore.HTTPStore) http.Handler {
		t.Helper()
		execution := engine.New(store, runtime.NewManager(t.TempDir()))
		ctx, cancel := context.WithCancel(t.Context())
		router, bg := NewWithNotificationsAndBackground(ctx, store, execution, nil, "", "", notification.New(store), BackgroundOptions{
			ExecutionStorage: ExecutionHTTPStorage{Runs: runs, Issues: issues, Projects: selectedStore.ProjectsRepo},
		})
		t.Cleanup(func() {
			cancel()
			bg.Stop()
		})
		return router
	}
	get := func(router http.Handler, path string, status int) *httptest.ResponseRecorder {
		t.Helper()
		req := authedRequest(t, httptest.NewRequest(http.MethodGet, path, nil), user)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != status {
			t.Fatalf("GET %s = %d, want %d: %s", path, rec.Code, status, rec.Body)
		}
		return rec
	}
	readIDs := func(response *httptest.ResponseRecorder) []string {
		t.Helper()
		var visible []domain.Run
		if err := json.Unmarshal(response.Body.Bytes(), &visible); err != nil {
			t.Fatal(err)
		}
		var ids []string
		for _, run := range visible {
			ids = append(ids, run.ID)
		}
		return ids
	}
	router := newRouter(selected)
	response := get(router, "/api/runs", http.StatusOK)
	want := []string{"legacy-visible-first", "stamped-visible", "legacy-visible-second", "personal-owner", "issue-less-owner", "legacy-missing-owner"}
	if mysql != nil {
		want = append(want, payloadOnlyRun)
	}
	if ids := readIDs(response); !slices.Equal(ids, want) {
		t.Fatalf("visible run IDs = %v, want %v", ids, want)
	}
	if strings.Contains(response.Body.String(), "detail-only-node-output") || stamped.Nodes["step"].Output != "detail-only-node-output" {
		t.Fatal("list rendering exposed node detail or changed the selected store's data")
	}
	if mysql != nil {
		if ids := readIDs(get(router, "/api/runs?projectId="+foreign, http.StatusOK)); len(ids) != 0 {
			t.Fatalf("foreign project filter exposed runs: %v", ids)
		}
		ids := readIDs(get(router, "/api/runs?projectId="+allowed, http.StatusOK))
		if !slices.Contains(ids, payloadOnlyRun) {
			t.Fatalf("explicit projectId query omitted payload-only legacy Run %q: got %v", payloadOnlyRun, ids)
		}
		if want := []string{"legacy-visible-first", "stamped-visible", "legacy-visible-second", payloadOnlyRun}; !slices.Equal(ids, want) {
			t.Fatalf("visible project run IDs = %v, want %v", ids, want)
		}
		const lookupFault = "fixture issue project read failed"
		callbacks := mysql.DB.Callback().Row()
		if err := callbacks.Before("gorm:row").Register("test:run-list-issue-projects", func(tx *gorm.DB) {
			if tx.Statement.Table == "issues" {
				_ = tx.AddError(errors.New(lookupFault))
			}
		}); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = callbacks.Remove("test:run-list-issue-projects") })
		if response := get(router, "/api/runs?projectId="+allowed, http.StatusServiceUnavailable); strings.Contains(response.Body.String(), lookupFault) {
			t.Fatalf("project-scope failure exposed database details: %s", response.Body)
		}
		return
	}
	if want := []string{"visible-issue", "foreign-issue", "missing-issue"}; len(issueBatches) != 1 || !slices.Equal(issueBatches[0], want) {
		t.Fatalf("queried issue IDs = %v, want one batch of %v", issueBatches, want)
	}

	response = get(router, "/api/runs?projectId=empty-project&responsible=me", http.StatusOK)
	if strings.TrimSpace(response.Body.String()) != "[]" || len(filters) != 2 || filters[1].ProjectID != "empty-project" ||
		filters[1].UserID != fmt.Sprint(user.ID) || len(issueBatches) != 1 {
		t.Fatalf("empty result or forwarded filters changed: %s, filters=%+v, issue reads=%v", response.Body, filters, issueBatches)
	}

	issueReadFailed = true
	response = get(router, "/api/runs", http.StatusServiceUnavailable)
	if strings.Contains(response.Body.String(), "legacy-foreign") || strings.Contains(response.Body.String(), "fixture issue reader unavailable") {
		t.Fatalf("scope failure exposed data: %s", response.Body)
	}

	// This explicit backend supplies review views but no ordinary list projection.
	reviewOnly := struct{ runstore.HTTPStore }{store.RunsRepo}
	get(newRouter(reviewOnly), "/api/runs", http.StatusServiceUnavailable)
}
