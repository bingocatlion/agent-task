// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"context"
	"errors"
	"net/http"
	"time"

	"agentflow/internal/issuestore"
	"agentflow/internal/repo"

	"github.com/gin-gonic/gin"
)

func (d deps) fixedIssueDeletion() issuestore.ExecutionDeletion {
	if d.issueDeletion != nil {
		return d.issueDeletion
	}
	return d.engine.IssueDeletion()
}

func (h issuesHandlers) deleteFixedIssue(c *gin.Context) {
	user, ok := h.requestUser(c.Request, true)
	if !ok || user == nil || user.IsGuest || user.ID <= 0 {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "请先登录"})
		return
	}
	ctx, cancel := context.WithTimeout(c.Request.Context(), 8*time.Second)
	defer cancel()
	store := h.fixedIssueDeletion()
	issueID := c.Param("id")
	projectID, err := store.IssueDeletionProjectID(ctx, issueID)
	if err != nil {
		respondIssueContent(c, err)
		return
	}
	if !h.requireProjectWriter(c, projectID) {
		return
	}
	name, id := actorLabel(user)
	actor := issuestore.ClosureActor{ID: id, Name: name, PlatformAdmin: h.isPlatformAdmin(c.Request),
		Login: user.LoginName, AllowlistedAdmin: repo.IsAllowlistedPlatformAdmin(user.LoginName)}
	force := c.Query("force") == "true"
	for range 8 {
		step, err := store.DeleteIssueStep(ctx, issueID, projectID, actor, force)
		if err != nil {
			respondFixedIssueDeletion(c, err)
			return
		}
		if step.Done {
			c.Status(http.StatusNoContent)
			return
		}
		if step.CleanupRunID != "" {
			break
		}
	}
	c.JSON(http.StatusAccepted, gin.H{"deleting": true})
}

func respondFixedIssueDeletion(c *gin.Context, err error) {
	switch {
	case errors.Is(err, issuestore.ErrIssueForceRequired):
		c.JSON(http.StatusConflict, gin.H{"error": err.Error(), "deletionRequiresForce": true})
	case errors.Is(err, issuestore.ErrIssueBusy):
		c.JSON(http.StatusConflict, gin.H{"error": err.Error(), "code": "issue_delete_busy"})
	case errors.Is(err, issuestore.ErrIssueDeletionUnverified), errors.Is(err, issuestore.ErrIssueDeletionConflict):
		c.JSON(http.StatusConflict, gin.H{"error": err.Error(), "code": "issue_delete_conflict"})
	default:
		respondIssueContent(c, err)
	}
}
