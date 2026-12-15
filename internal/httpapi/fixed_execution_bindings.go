// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"encoding/hex"
	"errors"
	"net/http"
	"strings"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/notification"
	"agentflow/internal/notificationstore"
	"agentflow/internal/repo"

	"github.com/gin-gonic/gin"
)

type fixedNotificationBindings struct {
	*deps
	store notificationstore.ExecutionBindingStore
}

func (h *fixedNotificationBindings) challenge(c *gin.Context) {
	// A public API token does not attest that the account owner signed in to
	// confirm linking the original private-chat sender.
	_, bearer := bearerToken(c.Request)
	user, ok := h.readRequestCredential(c.Request, false)
	if bearer || !ok || user == nil || user.ID <= 0 {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "请使用平台网页登录确认身份"})
		return
	}
	c.Header("Cache-Control", "no-store")
	var input struct {
		Token string `json:"token"`
	}
	if !decodeLimit(c, &input, 1024) {
		return
	}
	if _, err := hex.DecodeString(input.Token); err != nil || len(input.Token) != 64 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "绑定链接无效"})
		return
	}
	call := h.store.ExecutionBindingStatus
	if c.FullPath() == "/api/bot-bindings/claim" {
		if !botBindingSameOrigin(c) {
			c.JSON(http.StatusForbidden, gin.H{"error": "请从平台绑定页面操作"})
			return
		}
		call = h.store.ClaimExecutionBinding
	}
	view, err := call(c.Request.Context(), input.Token, user.ID)
	if err != nil {
		if _, ok := apperr.As(err); ok {
			respond(c, err)
		} else {
			c.JSON(http.StatusServiceUnavailable, gin.H{"error": "账号绑定暂不可用，请稍后重试"})
		}
		return
	}
	c.JSON(http.StatusOK, struct {
		notificationstore.ExecutionBindingView
		LoginName   string `json:"loginName"`
		ChannelName string `json:"channelName"`
	}{view, user.LoginName, botChannelName(domain.NotificationBot{Channel: view.Channel})})
}

func (h *fixedNotificationBindings) list(c *gin.Context) {
	user, ok := h.requestUser(c.Request, true)
	if !ok || user == nil || user.ID <= 0 {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "请先登录平台"})
		return
	}
	list, err := h.store.ListExecutionBindings(c.Request.Context(), user.ID)
	if err != nil {
		respond(c, err)
		return
	}
	c.Header("Cache-Control", "no-store")
	c.JSON(http.StatusOK, list)
}

func (h *fixedNotificationBindings) revoke(c *gin.Context) {
	user, ok := h.requestUser(c.Request, true)
	if !ok || user == nil || user.ID <= 0 {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "请先登录平台"})
		return
	}
	if err := h.store.RevokeExecutionBinding(c.Request.Context(), user.ID, c.Param("id")); err != nil {
		respond(c, err)
		return
	}
	c.Status(http.StatusNoContent)
}

func (h *notificationHandlers) fixedVerifyTarget(c *gin.Context) {
	if !notification.BotWorkersEnabled() {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "机器人配置维护中，请稍后再试", "code": "bot_maintenance"})
		return
	}
	bot, ok := h.find(c, true)
	if !ok {
		return
	}
	var body struct {
		TargetID string `json:"targetId"`
	}
	if !decodeLimit(c, &body, 1024) {
		return
	}
	user, ok := h.requestUser(c.Request, true)
	if !ok || user == nil || user.ID <= 0 {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "请先登录平台"})
		return
	}
	key, target := c.Query("requestId"), strings.TrimSpace(body.TargetID)
	if key == "" || len(key) > 128 || strings.TrimSpace(key) != key || target == "" || len(target) > 191 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "请提供有效的接收人和请求 ID", "code": "trial_request_invalid"})
		return
	}
	ctx := c.Request.Context()
	receipt, err := h.trial.Send(ctx, notificationstore.ExecutionTrialRequest{
		ProjectID: bot.ProjectID, BotID: bot.ID, TargetID: target, RequestID: key, ActorID: user.ID,
		ExpectedConfigVersion: bot.ConfigVersion, AllowlistedAdmin: repo.IsAllowlistedPlatformAdmin(user.LoginName),
	})
	if err != nil {
		switch {
		case errors.Is(err, notificationstore.ErrTrialConflict), errors.Is(err, notificationstore.ErrTrialSuperseded),
			errors.Is(err, notificationstore.ErrBotConfigChanged):
			c.JSON(http.StatusConflict, gin.H{"error": "试发请求或接收人已变化，请刷新后核对", "code": "trial_conflict"})
		case errors.Is(err, notificationstore.ErrTargetUnverified):
			c.JSON(http.StatusConflict, gin.H{"error": "只能试发给当前机器人已绑定的成员", "code": "push_target_unverified"})
		default:
			if _, ok := apperr.As(err); ok {
				respond(c, err)
			} else {
				c.JSON(http.StatusServiceUnavailable, gin.H{"error": "试发记录暂不可用，请使用原请求 ID 重试", "code": "trial_unavailable"})
			}
		}
		return
	}
	if receipt.Status == notificationstore.DeliverySent && receipt.Target != nil {
		c.JSON(http.StatusOK, receipt.Target)
		return
	}
	if receipt.Status == notificationstore.DeliverySending {
		c.JSON(http.StatusConflict, gin.H{"error": "原试发仍在处理，请使用同一请求 ID 继续核对", "code": "trial_sending"})
		return
	}
	c.JSON(http.StatusConflict, gin.H{"error": receipt.Detail, "code": "trial_" + receipt.Status, "outcome": receipt.Status})
}
