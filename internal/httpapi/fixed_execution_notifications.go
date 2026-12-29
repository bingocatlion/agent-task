// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"strings"

	"agentflow/internal/domain"
	"agentflow/internal/notificationstore"
	"agentflow/internal/repo"

	"github.com/gin-gonic/gin"
)

// FixedExecutionNotifications contains only the catalog and delivery history
// available without the legacy conversation and report workers.
type FixedExecutionNotifications interface {
	notificationstore.Catalog
	ListExecutionDeliveries(context.Context, string) ([]domain.NotificationDelivery, error)
	ExecutionDelivery(context.Context, string, string) (domain.NotificationDelivery, error)
	ApplyExecutionDeliveryAction(context.Context, string, string, notificationstore.DeliveryAction) error
	ListVerifiedNotificationRecipients(context.Context, domain.NotificationBot) ([]domain.BotChat, error)
}

type FixedExecutionTrial interface {
	Send(context.Context, notificationstore.ExecutionTrialRequest) (notificationstore.ExecutionTrialReceipt, error)
}

func registerFixedExecutionNotificationRoutes(g *gin.Engine, h *notificationHandlers) {
	write := func(c *gin.Context) {
		if !requireWriteOrigin(c) {
			c.Abort()
		}
	}
	g.GET("/api/notification-bots", h.bots)
	g.POST("/api/notification-bots", write, h.bots)
	g.PUT("/api/notification-bots/:id", write, h.bot)
	g.DELETE("/api/notification-bots/:id", write, h.bot)
	g.GET("/api/notification-bots/:id/sessions", h.sessions)
	g.GET("/api/notification-bots/:id/tenant", h.tenant)
	g.POST("/api/notification-bots/:id/tenant/confirm", write, h.tenantConfirm)
	g.POST("/api/notification-preview", h.preview)
	g.GET("/api/notification-deliveries", h.deliveries)
	g.POST("/api/notification-deliveries/:deliveryId/retry", write, h.retry)
	g.POST("/api/notification-deliveries/:deliveryId/confirm", write, h.confirm)
	if h.bindings != nil {
		binding := &fixedNotificationBindings{deps: h.deps, store: h.bindings}
		g.POST("/api/bot-bindings/status", binding.challenge)
		g.POST("/api/bot-bindings/claim", binding.challenge)
		g.GET("/api/bot-bindings", binding.list)
		g.DELETE("/api/bot-bindings/:id", write, binding.revoke)
		g.POST("/api/notification-bots/:id/targets/verify", write, h.fixedVerifyTarget)
	}
}

func (h *notificationHandlers) fixedDeliveryAction(c *gin.Context, confirm bool) {
	projectID := strings.TrimSpace(c.Query("projectId"))
	if !h.access(c, projectID, true) {
		return
	}
	ctx := c.Request.Context()
	item, err := h.fixedStore.ExecutionDelivery(ctx, projectID, c.Param("deliveryId"))
	if err != nil {
		respond(c, err)
		return
	}
	const missingBot = "机器人已删除或不属于当前项目"
	bot, ok := h.readNotificationBot(c, item.BotID, missingBot)
	if !ok {
		return
	}
	if bot.ProjectID != projectID {
		c.JSON(http.StatusNotFound, gin.H{"error": missingBot})
		return
	}
	if !h.managed(c, bot) {
		return
	}
	user, ok := h.requestUser(c.Request, true)
	if !ok || user == nil {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "请先登录"})
		return
	}
	action := notificationstore.DeliveryAction{Kind: "retry", ActorID: user.ID, AllowlistedAdmin: repo.IsAllowlistedPlatformAdmin(user.LoginName)}
	if confirm {
		action.Kind = "confirm"
	}
	requestID, keyed := c.GetQuery("requestId")
	generation, fenced := c.GetQuery("expectedGeneration")
	if keyed || fenced {
		version, parseErr := strconv.Atoi(generation)
		if parseErr != nil || version < 0 || requestID == "" || len(requestID) > 128 || strings.TrimSpace(requestID) != requestID {
			c.JSON(http.StatusBadRequest, gin.H{"error": "请同时提供有效的 requestId 和 expectedGeneration"})
			return
		}
		action.RequestID, action.ExpectedGeneration = requestID, &version
	}
	err = h.fixedStore.ApplyExecutionDeliveryAction(ctx, projectID, item.ID, action)
	switch {
	case errors.Is(err, notificationstore.ErrDeliveryActionConflict):
		c.JSON(http.StatusConflict, gin.H{"error": "该请求 ID 已用于其他发送记录操作", "code": "CONFLICT"})
	case errors.Is(err, notificationstore.ErrDeliveryActionUnknown):
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "提交结果待核对，请使用原请求 ID 重试", "code": "COMMIT_UNKNOWN"})
	case errors.Is(err, notificationstore.ErrDeliveryGeneration), errors.Is(err, notificationstore.ErrDeliveryRetryUnsafe):
		c.JSON(http.StatusConflict, gin.H{"error": "当前发送状态或代次不允许该操作，请刷新后重试"})
	default:
		respond(c, err)
	}
}
