// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/notificationstore"
)

// RecordBotTenantCandidate is called only after a trusted receiver verifies
// the incoming provider event. Stale credentials cannot establish a scope.
func (r *NotificationsRepo) RecordBotTenantCandidate(id, tenantKey, eventID string, credentialVersion int64) (string, error) {
	tenantKey = strings.TrimSpace(tenantKey)
	bot, err := r.updateNotificationTenant(id, func(bot *domain.NotificationBot) error {
		if tenantKey == "" || len(tenantKey) > 191 || !bot.Enabled || !bot.SecretConfigured ||
			bot.ChannelKind() == domain.BotChannelWeCom || bot.CredentialVersion != credentialVersion {
			return notificationstore.ErrBotTenantCandidate
		}
		applyNotificationTenantObservation(bot, tenantKey, eventID, time.Now().UTC())
		return nil
	})
	return bot.TenantState, err
}

func applyNotificationTenantObservation(bot *domain.NotificationBot, tenantKey, eventID string, now time.Time) {
	if bot.TenantState == domain.BotTenantLocked || bot.TenantState == domain.BotTenantConflict {
		return
	}
	credentialVersion := bot.CredentialVersion
	candidate := &domain.TenantCandidate{TenantKey: tenantKey, EventID: truncateNotificationMetadata(eventID), ReceivedAt: now, CredentialVersion: credentialVersion}
	switch {
	case bot.TenantExpected == tenantKey:
		bot.TenantCandidate = candidate
		lockNotificationTenant(bot, tenantKey, bot.TenantExpectedBy, now)
	case bot.TenantExpected != "":
		candidate.TenantKey, candidate.Conflict = bot.TenantExpected, tenantKey
		bot.TenantCandidate, bot.TenantState = candidate, domain.BotTenantConflict
	case bot.TenantCandidate == nil || bot.TenantCandidate.CredentialVersion != credentialVersion:
		bot.TenantCandidate, bot.TenantState = candidate, domain.BotTenantAwaiting
	case bot.TenantCandidate.TenantKey != tenantKey:
		bot.TenantCandidate.Conflict, bot.TenantState = tenantKey, domain.BotTenantConflict
	}
}

func (r *NotificationsRepo) ConfirmBotTenant(id, tenantKey string, expectedVersion int64, actor int64) (domain.NotificationBot, error) {
	return r.updateNotificationTenant(id, func(bot *domain.NotificationBot) error {
		if bot.ConfigVersion != expectedVersion {
			return notificationstore.ErrBotConfigChanged
		}
		candidate := bot.TenantCandidate
		if !bot.Enabled || tenantKey == "" || bot.TenantState != domain.BotTenantAwaiting || candidate == nil ||
			candidate.Conflict != "" || candidate.TenantKey != tenantKey || candidate.CredentialVersion != bot.CredentialVersion {
			return notificationstore.ErrBotTenantCandidate
		}
		lockNotificationTenant(bot, tenantKey, actor, time.Now().UTC())
		return nil
	})
}

func lockNotificationTenant(bot *domain.NotificationBot, tenantKey string, actor int64, now time.Time) {
	bot.TenantKey, bot.TenantState, bot.TenantConfirmedBy, bot.TenantConfirmedAt = tenantKey, domain.BotTenantLocked, actor, &now
	bot.ConfigVersion++
	bot.UpdatedAt = now
}

func (r *NotificationsRepo) RediscoverBotTenant(id string, expectedVersion int64) (domain.NotificationBot, error) {
	return r.updateNotificationTenant(id, func(bot *domain.NotificationBot) error {
		if bot.ConfigVersion != expectedVersion {
			return notificationstore.ErrBotConfigChanged
		}
		if bot.TenantState == domain.BotTenantLocked || bot.ChannelKind() == domain.BotChannelWeCom {
			return notificationstore.ErrBotTenantCandidate
		}
		bot.TenantCandidate, bot.TenantState = nil, domain.BotTenantAwaiting
		bot.ConfigVersion++
		bot.UpdatedAt = time.Now().UTC()
		return nil
	})
}

func (r *NotificationsRepo) SetBotTenantName(id, name string, expectedVersion int64) error {
	_, err := r.updateNotificationTenant(id, func(bot *domain.NotificationBot) error {
		if bot.ConfigVersion != expectedVersion {
			return notificationstore.ErrBotConfigChanged
		}
		bot.TenantName = truncateNotificationMetadata(name)
		return nil
	})
	return err
}

func (r *NotificationsRepo) updateNotificationTenant(id string, apply func(*domain.NotificationBot) error) (domain.NotificationBot, error) {
	return transaction(context.Background(), r.db.Client(), func(ctx context.Context) (domain.NotificationBot, error) {
		doc, err := r.readBot(ctx, id, true)
		if err != nil {
			return domain.NotificationBot{}, err
		}
		bot, err := doc.bot()
		if err != nil {
			return domain.NotificationBot{}, err
		}
		if err := apply(&bot); err != nil {
			return domain.NotificationBot{}, err
		}
		return r.writeNotificationBot(ctx, doc, bot, false)
	})
}

func truncateNotificationMetadata(value string) string {
	runes := []rune(strings.TrimSpace(value))
	if len(runes) > 191 {
		runes = runes[:191]
	}
	return string(runes)
}
