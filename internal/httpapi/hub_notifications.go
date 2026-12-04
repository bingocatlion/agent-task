// SPDX-License-Identifier: GPL-3.0-only
package httpapi

import (
	"errors"
	"net/http"
	"strings"

	"agentflow/internal/domain"
	"agentflow/internal/repo"

	"github.com/gin-gonic/gin"
	"gorm.io/gorm"
)

// hubEvent accepts only structured event references from a project bot manager.
func (h *notificationHandlers) hubEvent(c *gin.Context) {
	c.Header("Cache-Control", "no-store")
	_, bearer := bearerToken(c.Request)
	user, authenticated := h.requestUser(c.Request, true)
	if !bearer || !authenticated || user == nil || user.ID <= 0 {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "a valid API token is required"})
		return
	}

	projectID := strings.TrimSpace(c.Query("projectId"))
	if projectID == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "projectId is required"})
		return
	}
	project, ok := h.repo.Project(projectID)
	bot, err := h.repo.NotificationBot(c.Param("id"))
	if !ok || err != nil || bot.ProjectID != projectID || bot.ID != c.Param("id") {
		c.JSON(http.StatusNotFound, gin.H{"error": "notification bot not found in project"})
		return
	}
	if !h.isPlatformAdmin(c.Request) && (!project.HasWritableMember(user.ID) || !canManageNotificationBot(project, bot, user.ID)) {
		c.JSON(http.StatusForbidden, gin.H{"error": "notification bot manager permission is required"})
		return
	}

	var notice domain.HubEventNotice
	if !decodeLimit(c, &notice, 4096) {
		return
	}
	delivery, err := h.repo.QueueHubEventNotice(c.Request.Context(), projectID, bot.ID, notice)
	switch {
	case errors.Is(err, repo.ErrHubNoticeEvent):
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error(), "code": "invalid_hub_event"})
	case errors.Is(err, gorm.ErrRecordNotFound):
		c.JSON(http.StatusNotFound, gin.H{"error": "notification bot not found in project"})
	case errors.Is(err, repo.ErrHubNoticeConflict):
		c.JSON(http.StatusConflict, gin.H{"error": err.Error(), "code": "hub_event_conflict"})
	case errors.Is(err, repo.ErrHubNoticeTarget):
		c.JSON(http.StatusConflict, gin.H{"error": err.Error(), "code": "target_unavailable"})
	case err != nil:
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "notification receipt unavailable"})
	default:
		c.JSON(http.StatusOK, gin.H{"id": delivery.ID, "status": delivery.Status,
			"sentAt": delivery.SentAt, "receiptSource": delivery.ReceiptSource})
	}
}
