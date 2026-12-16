// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"net/http"
	"strings"
	"testing"

	"agentflow/internal/domain"
	"github.com/gin-gonic/gin"
)

func TestExecutionProjectRejectsForeignWorkflowAndRunnerTask(t *testing.T) {
	store, _ := dispatchTestPlatform(t)
	const foreign = "foreign-project"
	if err := store.PutProject(domain.Project{ID: foreign, Name: "Other project", OwnerID: 1}); err != nil {
		t.Fatal(err)
	}
	if err := store.PutWorkflow(domain.WorkflowDefinition{
		ID: "foreign-flow", Name: "Other workflow", ProjectID: foreign, Shared: true,
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.PutRun(domain.Run{ID: "foreign-run", WorkflowID: "foreign-flow", Status: "succeeded",
		ExecutionContext: domain.TelemetryContext{ProjectID: foreign},
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.PutRunnerTask(domain.RunnerTask{ID: "foreign-task", Provider: "shell", RunID: "foreign-run"}); err != nil {
		t.Fatal(err)
	}
	d := &deps{repo: store, executionProjectID: "platform"}
	router := gin.New()
	router.Use(d.restrictExecutionProject())
	router.POST("/api/runs/dispatch", (&runsHandlers{deps: d}).runs)
	router.POST("/runners/tasks/:id/start", func(c *gin.Context) { c.Status(http.StatusNoContent) })
	for _, req := range []struct {
		path, body, message string
	}{
		{"/api/runs/dispatch", strings.ReplaceAll(dispatchTestPayload, "dispatch-flow", "foreign-flow"), "workflow is outside"},
		{"/api/runs/dispatch", strings.ReplaceAll(dispatchTestPayload, "platform", foreign), "request is outside"},
		{"/runners/tasks/foreign-task/start", "", "request is outside"},
	} {
		response := doJSON(t, router, http.MethodPost, req.path, req.body, nil)
		if response.Code != http.StatusForbidden || !strings.Contains(response.Body.String(), req.message) {
			t.Fatalf("%s did not reject the foreign work: %d %s", req.path, response.Code, response.Body)
		}
	}
}
