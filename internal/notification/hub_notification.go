// SPDX-License-Identifier: GPL-3.0-only
package notification

import (
	"context"
	"errors"
	"time"

	"agentflow/internal/botinteraction"
	"agentflow/internal/domain"
	"agentflow/internal/repo"
)

var errHubNotificationTargetChanged = errors.New("Hub 通知接收方已变更或不可用")

func hasHubNotificationTarget(bot domain.NotificationBot, item domain.NotificationDelivery) bool {
	return bot.Enabled && bot.ProjectID == item.ProjectID && bot.Target != nil &&
		bot.Target.ID == item.TargetID && bot.Target.Type == item.TargetType
}

// processHubWeCom persists intent immediately before calling the provider.
// WeCom has no idempotent retry key for this send, so an ambiguous attempt is
// settled as unknown and can be reconciled by an administrator.
func (s *Service) processHubWeCom(ctx context.Context, item domain.NotificationDelivery, bot domain.NotificationBot, content string) (bool, error) {
	now := time.Now().UTC()
	finish := func(status, detail string, next time.Time) (bool, error) {
		return true, s.Store.FinishNotificationPush(item, repo.NotificationPushResult{Status: status, Detail: detail, Next: next})
	}
	if item.SendStartedAtUS > 0 {
		return finish("send_unknown", "上一次发送中断，无法确认是否送达", now)
	}
	if !hasHubNotificationTarget(bot, item) {
		return finish("target_unavailable", errHubNotificationTargetChanged.Error(), now)
	}

	var began, resumed bool
	var intentErr error
	err := s.send(ctx, bot, item.TargetID, content, func() error {
		_, _, resumed, intentErr = s.Store.BeginNotificationPush(item)
		began = intentErr == nil && !resumed
		if resumed {
			return botinteraction.ErrCardDeliveryUnknown
		}
		return intentErr
	})
	if errors.Is(intentErr, repo.ErrHubNoticeTarget) {
		return finish("target_unavailable", errHubNotificationTargetChanged.Error(), now)
	}
	if intentErr != nil {
		return true, intentErr
	}
	if err == nil {
		return finish("sent", "", now)
	}
	if resumed || (began && classifyProviderSend(err).Outcome == botinteraction.Unknown) {
		return finish("send_unknown", "发送结果待核对，无法确认是否送达", now)
	}
	var providerErr *ProviderError
	if errors.As(err, &providerErr) {
		switch {
		case providerErr.awaitingAuthorization():
			return finish("awaiting_authorization", providerErr.Error(), now)
		case providerErr.Code == 404:
			return finish("target_unavailable", providerErr.Error(), now)
		}
	}
	if began || item.Attempts >= 5 {
		return finish("failed", "发送未成功，请检查通知通道后重试", now)
	}
	return finish("pending", "发送前检查未完成，等待重试", now.Add(notificationBackoff(item.Attempts)))
}
