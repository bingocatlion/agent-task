// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"errors"
	"net/http"

	"agentflow/internal/domain"
	"agentflow/internal/issuestore"
	"agentflow/internal/repo"

	"github.com/gin-gonic/gin"
)

func (d deps) fixedIssueClosure() issuestore.Closure {
	if d.issueClosure != nil {
		return d.issueClosure
	}
	return d.engine.IssueClosure()
}

func (h issuesHandlers) changeFixedIssueClosure(reopen bool) gin.HandlerFunc {
	return func(c *gin.Context) {
		user, ok := h.requestUser(c.Request, true)
		if !ok || user == nil || user.IsGuest || user.ID <= 0 {
			c.JSON(http.StatusUnauthorized, gin.H{"error": "请先登录"})
			return
		}
		issueID := c.Param("id")
		projectID, ok := h.fixedIssueProject(c, issueID)
		if !ok || !h.requireProjectWriter(c, projectID) {
			return
		}
		name, id := actorLabel(user)
		actor := issuestore.ClosureActor{ID: id, Name: name, PlatformAdmin: h.isPlatformAdmin(c.Request),
			Login: user.LoginName, AllowlistedAdmin: repo.IsAllowlistedPlatformAdmin(user.LoginName)}
		store := h.fixedIssueClosure()
		var changed domain.Issue
		var err error
		if reopen {
			changed, err = store.ReopenExecutionIssue(c.Request.Context(), issueID, projectID, actor)
		} else {
			changed, err = store.CloseExecutionIssue(c.Request.Context(), issueID, projectID, actor)
		}
		switch {
		case err == nil:
			h.writeIssueView(c, http.StatusOK, changed)
		case errors.Is(err, issuestore.ErrIssueCloseBusy):
			c.JSON(http.StatusConflict, gin.H{"error": err.Error(), "code": "issue_close_busy"})
		case errors.Is(err, issuestore.ErrIssueReopenTracker), errors.Is(err, issuestore.ErrIssueReopenUnavailable):
			c.JSON(http.StatusConflict, gin.H{"error": err.Error(), "code": "issue_reopen_conflict"})
		default:
			respondIssueContent(c, err)
		}
	}
}
