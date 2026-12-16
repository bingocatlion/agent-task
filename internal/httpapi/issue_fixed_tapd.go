// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"net/http"
	"strings"

	"agentflow/internal/domain"
	"agentflow/internal/issuestore"
	"agentflow/internal/repo"

	"github.com/gin-gonic/gin"
)

func (h issuesHandlers) syncFixedTAPD(store issuestore.TAPDIssues, importing bool) gin.HandlerFunc {
	return func(c *gin.Context) {
		user, ok := h.requestUser(c.Request, true)
		if !ok || user.ID <= 0 {
			c.JSON(http.StatusUnauthorized, gin.H{"error": "请先登录"})
			return
		}
		label, id := actorLabel(user)
		command := issuestore.TAPDCommand{Actor: domain.IssueOperation{Actor: label, ActorUserID: id},
			LoginName: user.LoginName, AllowlistedAdmin: repo.IsAllowlistedPlatformAdmin(user.LoginName)}
		if importing {
			var req tapdIssueImportRequest
			if !decode(c, &req) {
				return
			}
			command.ProjectID, command.URL = strings.TrimSpace(req.ProjectID), req.URL
			command.WorkflowID = strings.TrimSpace(req.WorkflowID)
			command.RepositoryIDs = tapdImportRepositoryIDs(req.RepositoryID, req.RepositoryIDs)
			command.BaseBranch, command.RepositoryBranches = req.BaseBranch, req.RepositoryBranches
		} else {
			command.IssueID = c.Param("id")
		}
		issue, err := store.SyncTAPDIssue(c.Request.Context(), command)
		if err != nil {
			respondIssueContent(c, err)
			return
		}
		if importing {
			c.JSON(http.StatusOK, issue)
			return
		}
		h.writeIssueView(c, http.StatusOK, issue)
	}
}
