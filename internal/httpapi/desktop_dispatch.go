// SPDX-License-Identifier: GPL-3.0-only
package httpapi

import (
	"errors"
	"net/http"
	"strings"

	"agentflow/internal/auth"
	"agentflow/internal/runnerstore"

	"github.com/gin-gonic/gin"
)

// DesktopDispatchOptions binds an in-process identity to the packaged Hub.
// Only the desktop launcher supplies this configuration.
type DesktopDispatchOptions struct {
	UserID int64
	Token  string
}

func (d *deps) isDesktopDispatchUser(id int64) bool {
	return d.desktopDispatch != nil && d.desktopDispatch.UserID == id
}

func (d *deps) desktopProjectGranted(id string, userID int64) bool {
	return d.runnerTeamAccess().ProjectWritableBy(id, userID)
}

func (d *deps) desktopDispatchUser(c *gin.Context) (*auth.User, bool) {
	if !isLoopbackAddr(c.Request.RemoteAddr) {
		return nil, false
	}
	id := d.desktopDispatch.UserID
	switch method, route := c.Request.Method, c.FullPath(); {
	case method == http.MethodPost && route == "/api/runs/dispatch":
		// The run handler validates the project from the decoded command.
	case method == http.MethodGet && (route == "/api/runners" || route == "/api/runs/by-dispatch-key/:key"),
		method == http.MethodPost && route == "/api/runs/dispatch/:key/seal":
		if !d.desktopProjectGranted(c.Query("projectId"), id) {
			return nil, false
		}
	case method == http.MethodGet && route == "/api/runs/:id",
		method == http.MethodPost && route == "/api/runs/:id/cancel":
		run, err := d.runHTTPStorage().RunHeader(c.Param("id"))
		if err != nil || run.ID == "" || run.ExecutionContext.ResponsibleUserID != id ||
			!d.desktopProjectGranted(run.ExecutionContext.ProjectID, id) {
			return nil, false
		}
	default:
		return nil, false
	}
	user, exists := d.identity(id)
	if !exists {
		return nil, false
	}
	actor := domainUserToAuth(user)
	if actor.IsPlatformAdmin {
		return nil, false
	}
	return actor, true
}

func (h *projectsHandlers) grantDesktopRunner(c *gin.Context) {
	user, ok := h.interactiveUser(c.Request)
	if !ok || user.ID <= 0 || !isLoopbackAddr(c.Request.RemoteAddr) {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "请先登录本地执行服务"})
		return
	}
	if c.GetHeader("Origin") != "http://"+c.Request.Host {
		c.JSON(http.StatusForbidden, gin.H{"error": "invalid request origin"})
		return
	}
	var input struct {
		RunnerID   string `json:"runnerId"`
		WorkflowID string `json:"workflowId"`
	}
	if !decode(c, &input) {
		return
	}
	project := c.Param("id")
	flow, found := h.workflowCatalog().Workflow(strings.TrimSpace(input.WorkflowID))
	if !found || (!flow.Shared && !flow.Generic && flow.ProjectID != project) {
		c.JSON(http.StatusBadRequest, gin.H{"error": "请选择当前项目可用的工作流"})
		return
	}
	id := h.desktopDispatch.UserID
	if err := h.runnerTeamAccess().GrantDesktopRunner(project, strings.TrimSpace(input.RunnerID), user.ID, id); err != nil {
		switch {
		case errors.Is(err, runnerstore.ErrProjectDenied), errors.Is(err, runnerstore.ErrShareForbidden):
			c.JSON(http.StatusForbidden, gin.H{"error": err.Error()})
		case errors.Is(err, runnerstore.ErrNotFound):
			c.JSON(http.StatusNotFound, gin.H{"error": err.Error()})
		default:
			respond(c, err)
		}
		return
	}
	c.JSON(http.StatusOK, gin.H{"ok": true})
}
