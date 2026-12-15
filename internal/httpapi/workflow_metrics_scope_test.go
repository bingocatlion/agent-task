// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"agentflow/internal/auth"
	"agentflow/internal/domain"
	"agentflow/internal/repo"

	"github.com/gin-gonic/gin"
)

func TestWorkflowMetricsSelectedStoreProjectScope(t *testing.T) {
	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
	s, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	for _, project := range []domain.Project{
		{ID: "metrics-a", Name: "A", OwnerID: 701},
		{ID: "metrics-b", Name: "B", OwnerID: 702},
	} {
		if err := s.PutProject(project); err != nil {
			t.Fatal(err)
		}
	}
	for _, id := range []string{"common", "unused"} {
		if err := s.PutWorkflow(domain.WorkflowDefinition{ID: id, Name: id, ProjectID: "metrics-a", Shared: true}); err != nil {
			t.Fatal(err)
		}
	}
	for _, run := range []domain.Run{
		{ID: "a", WorkflowID: "common", Status: "succeeded", ExecutionContext: domain.TelemetryContext{ProjectID: "metrics-a"}, Usage: domain.TokenUsage{TotalTokens: 17}},
		{ID: "b", WorkflowID: "common", Status: "failed", ExecutionContext: domain.TelemetryContext{ProjectID: "metrics-b"}, Usage: domain.TokenUsage{TotalTokens: 23}},
		{ID: "past", WorkflowID: "retired", Status: "failed", ExecutionContext: domain.TelemetryContext{ProjectID: "metrics-a"}},
	} {
		if err := s.PutRun(run); err != nil {
			t.Fatal(err)
		}
	}

	d := &deps{}
	ExecutionHTTPStorage{Runs: s.RunsRepo, Projects: s.ProjectsRepo, Workflows: s.CatalogRepo}.configure(d)
	h := &runsHandlers{deps: d}
	router := gin.New()
	router.GET("/api/workflow-metrics", h.workflowMetrics)
	read := func(uid int64) map[string]domain.WorkflowMetrics {
		t.Helper()
		req := httptest.NewRequest(http.MethodGet, "/api/workflow-metrics", nil)
		req = req.WithContext(context.WithValue(req.Context(), requestUserContextKey{}, &auth.User{ID: uid, LoginName: "metrics-reader"}))
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		var rows []domain.WorkflowMetrics
		if rec.Code != http.StatusOK || json.Unmarshal(rec.Body.Bytes(), &rows) != nil {
			t.Fatalf("workflow metrics response: %d %s", rec.Code, rec.Body.String())
		}
		out := make(map[string]domain.WorkflowMetrics)
		for _, m := range rows {
			out[m.WorkflowID] = m
		}
		return out
	}

	a := read(701)
	if m := a["common"]; m.TotalRuns != 1 || m.SucceededRuns != 1 || m.FailedRuns != 0 || m.TotalTokens != 17 || len(m.RecentRuns) != 1 || m.RecentRuns[0].ID != "a" {
		t.Fatalf("shared metrics for A: %+v", m)
	}
	if m, ok := a["unused"]; !ok || m.TotalRuns != 0 || a["retired"].TotalRuns != 1 {
		t.Fatalf("unexpected catalog or historical metrics: %+v", a)
	}
	b := read(702)
	if m := b["common"]; m.TotalRuns != 1 || m.FailedRuns != 1 || m.TotalTokens != 23 || len(m.RecentRuns) != 1 || m.RecentRuns[0].ID != "b" {
		t.Fatalf("shared metrics for B: %+v", m)
	}
	if _, ok := b["retired"]; ok {
		t.Fatal("historical workflow outside project scope")
	}
	if m, ok := read(703)["common"]; !ok || m.TotalRuns != 0 || len(m.RecentRuns) != 0 {
		t.Fatalf("shared metrics without membership: %+v", m)
	}
}
