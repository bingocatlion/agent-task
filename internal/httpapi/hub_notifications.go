// SPDX-License-Identifier: GPL-3.0-only
package httpapi

import (
	"errors"
	"net/http"
	"strconv"
	"strings"

	"agentflow/internal/domain"
	"agentflow/internal/notificationstore"

	"github.com/gin-gonic/gin"
)

// hubEvent queues a structured event or reads its receipt for a project bot manager.
func (h *notificationHandlers) hubEvent(c *gin.Context) {
	if !h.requireNotificationWorkers(c) {
		return
	}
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
	if h.hubProjects == nil || h.hubNotices == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "notification receipt unavailable"})
		return
	}
	const missingBot = "notification bot not found in project"
	project, ok := h.hubProjects.Project(projectID)
	if !ok {
		c.JSON(http.StatusNotFound, gin.H{"error": missingBot})
		return
	}
	bot, ok := h.readNotificationBot(c, c.Param("id"), missingBot)
	if !ok {
		return
	}
	if bot.ProjectID != projectID || bot.ID != c.Param("id") {
		c.JSON(http.StatusNotFound, gin.H{"error": missingBot})
		return
	}
	if !h.isPlatformAdmin(c.Request) && (!project.HasWritableMember(user.ID) || !canManageNotificationBot(project, bot, user.ID)) {
		c.JSON(http.StatusForbidden, gin.H{"error": "notification bot manager permission is required"})
		return
	}

	if c.Request.Method == http.MethodGet {
		h.hubEventReceipt(c, projectID, bot.ID)
		return
	}
	var notice domain.HubEventNotice
	if !decodeLimit(c, &notice, 4096) {
		return
	}
	delivery, err := h.hubNotices.EnqueueHubNotice(c.Request.Context(), projectID, bot.ID, notice)
	switch {
	case errors.Is(err, notificationstore.ErrHubNoticeEvent):
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error(), "code": "invalid_hub_event"})
	case errors.Is(err, notificationstore.ErrHubNoticeNotFound):
		c.JSON(http.StatusNotFound, gin.H{"error": "notification bot not found in project"})
	case errors.Is(err, notificationstore.ErrHubNoticeConflict):
		c.JSON(http.StatusConflict, gin.H{"error": err.Error(), "code": "hub_event_conflict"})
	case errors.Is(err, notificationstore.ErrHubNoticeTarget):
		c.JSON(http.StatusConflict, gin.H{"error": err.Error(), "code": "target_unavailable"})
	case errors.Is(err, notificationstore.ErrDeliveryActionUnknown):
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "Repeat the original Hub event to reconcile its delivery receipt.", "code": "COMMIT_UNKNOWN"})
	case err != nil:
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "notification receipt unavailable"})
	default:
		c.JSON(http.StatusOK, gin.H{"id": delivery.ID, "status": delivery.Status, "eventType": delivery.EventType,
			"sentAt": delivery.SentAt, "receiptSource": delivery.ReceiptSource})
	}
}

func (h *notificationHandlers) hubEventReceipt(c *gin.Context, projectID, botID string) {
	cursor, err := strconv.ParseInt(c.Query("cursor"), 10, 64)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "cursor must be a positive integer", "code": "invalid_hub_event"})
		return
	}
	notice := domain.HubEventNotice{Source: c.Query("source"), Project: c.Query("hubProject"), Cursor: cursor}
	delivery, err := h.hubNotices.LookupHubNoticeReceipt(c.Request.Context(), projectID, botID, notice)
	switch {
	case errors.Is(err, notificationstore.ErrHubNoticeEvent):
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error(), "code": "invalid_hub_event"})
	case errors.Is(err, notificationstore.ErrHubNoticeNotFound):
		c.JSON(http.StatusNotFound, gin.H{"error": "Hub notification receipt not found", "code": "hub_receipt_not_found"})
	case err != nil:
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "notification receipt unavailable"})
	default:
		receipt := gin.H{"id": delivery.ID, "status": delivery.Status, "eventType": delivery.EventType,
			"sentAt": delivery.SentAt, "receiptSource": delivery.ReceiptSource,
			"deliveryGeneration": delivery.DeliveryGeneration, "archived": delivery.TargetID == ""}
		if delivery.Status == "sent" && delivery.ReceiptSource == "platform" && delivery.PlatformMessageID != "" {
			receipt["platformMessageId"] = delivery.PlatformMessageID
		}
		c.JSON(http.StatusOK, receipt)
	}
}
