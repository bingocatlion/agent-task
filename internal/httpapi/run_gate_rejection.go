// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"net/http"

	"agentflow/internal/domain"
	"agentflow/internal/repo"

	"github.com/gin-gonic/gin"
)

func (h *runsHandlers) rejectFixedApproval(c *gin.Context) {
	user, ok := h.requestUser(c.Request, true)
	if !ok || user == nil || user.IsGuest || user.ID <= 0 {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "请先登录"})
		return
	}
	var req domain.RejectRequest
	runID := c.Param("id")
	if !decode(c, &req) || rejectBlockedIssueRun(h.deps, c, runID) {
		return
	}
	respond(c, h.engine.RejectApprovalAs(runID, req, user.ToDomain(), repo.IsAllowlistedPlatformAdmin(user.LoginName)))
}
