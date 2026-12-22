// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"net/http"

	"github.com/gin-gonic/gin"
)

func (d *deps) restrictExecutionProject() gin.HandlerFunc {
	return func(c *gin.Context) {
		if d.allowedExecutionProjectRoute(c) {
			c.Next()
			return
		}
		c.AbortWithStatusJSON(http.StatusForbidden, gin.H{"error": "request is outside the authorized execution project"})
	}
}

func (d *deps) allowedExecutionProjectRoute(c *gin.Context) bool {
	switch c.Request.Method + " " + c.FullPath() {
	case "GET /api/health", "GET /api/auth/current", "POST /api/auth/password",
		"GET /api/projects", "GET /api/runners", "POST /api/runners/bind-codes", "PUT /api/runners/:id/shared-projects",
		"GET /runners/health", "GET /runners/connect", "POST /runners/register",
		"POST /runners/heartbeat", "POST /runners/disconnect", "POST /runners/deregister",
		"GET /runners/privileged-sandbox", "POST /runners/tasks/claim",
		"POST /api/runs/dispatch", "POST /internal/workspace-checkpoint":
		return true
	case "GET /api/runs/by-dispatch-key/:key", "GET /api/runs/action-inbox":
		return c.Query("projectId") == d.executionProjectID
	case "GET /api/runs/:id", "GET /api/runs/:id/wait", "GET /api/runs/:id/logs",
		"GET /api/runs/:id/artifacts/:name":
		return d.ownsExecutionRun(c.Param("id"))
	case "POST /api/runs/:id/approve":
		id := c.Param("id")
		return d.ownsExecutionRun(id) && d.repo.RunsRepo.ScyllaMySQLRuntimeRunWritable(id)
	case "POST /runners/tasks/:id/start", "POST /runners/tasks/:id/lease/renew", "POST /runners/tasks/:id/events",
		"POST /runners/tasks/:id/complete", "GET /runners/tasks/:id/input-file", "PUT /runners/tasks/:id/output-file",
		"GET /runners/tasks/:id/control":
		task, ok := d.repo.RunnersRepo.RunnerTask(c.Param("id"))
		return ok && d.ownsExecutionRun(task.RunID) && d.repo.RunsRepo.ScyllaMySQLRuntimeRunWritable(task.RunID)
	default:
		return false
	}
}

func (d *deps) ownsExecutionRun(id string) bool {
	run, ok := d.repo.RunsRepo.Run(id)
	return ok && run.ExecutionContext.ProjectID == d.executionProjectID
}
