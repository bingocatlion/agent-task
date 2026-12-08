package repo

import (
	"context"
	"errors"
	"time"

	"agentflow/internal/domain"
	"gorm.io/gorm"
)

var ErrNotificationTrialSuperseded = errors.New("试发记录已由另一发送流程接管")

// RecordVerifiedPushTrial settles the exact provider attempt and verifies
// the same active binding together. A confirmed send is kept if the target
// changed while the provider was replying, without verifying the new target.
func (r *NotificationsRepo) RecordVerifiedPushTrial(ctx context.Context, item domain.NotificationDelivery,
	bot domain.NotificationBot, binding domain.BotUserBinding, messageID string,
) (time.Time, error) {
	if item.EventType != "test" || item.BotID != bot.ID || item.ProjectID != bot.ProjectID ||
		item.TargetID != binding.SenderID || item.SendKey == "" || item.LeaseToken == "" ||
		item.SendStartedAtUS <= 0 || item.DeliveryGeneration <= 0 {
		return time.Time{}, ErrNotificationTrialSuperseded
	}
	var sentAt time.Time
	var targetChanged bool
	err := r.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		current, err := r.lockTrialBinding(tx, bot, binding)
		if err != nil && !errors.Is(err, ErrNotificationTargetUnverified) {
			return err
		}
		targetChanged = err != nil
		nowUS, err := r.dbNowUS(tx)
		if err != nil {
			return err
		}
		sentAt = time.UnixMicro(nowUS).UTC()
		updates := notificationPushUpdates(NotificationPushResult{Status: "sent", Next: sentAt, PlatformMessageID: messageID}, sentAt)
		result := tx.Model(&domain.NotificationDelivery{}).
			Where("id = ? AND project_id = ? AND bot_id = ? AND event_type = ? AND target_id = ? AND target_type = ?",
				item.ID, item.ProjectID, item.BotID, "test", item.TargetID, item.TargetType).
			Where("status = ? AND lease_token = ? AND send_key = ? AND delivery_generation = ? AND send_started_at_us = ?",
				"sending", item.LeaseToken, item.SendKey, item.DeliveryGeneration, item.SendStartedAtUS).Updates(updates)
		if result.Error != nil {
			return result.Error
		}
		if result.RowsAffected != 1 {
			return ErrNotificationTrialSuperseded
		}
		if targetChanged {
			return nil
		}
		return tx.Model(&current).UpdateColumn("target_verified_at", sentAt).Error
	})
	if err != nil {
		return time.Time{}, err
	}
	if targetChanged {
		return time.Time{}, ErrNotificationTargetUnverified
	}
	return sentAt, nil
}

func (r *NotificationsRepo) lockTrialBinding(tx *gorm.DB, bot domain.NotificationBot, binding domain.BotUserBinding) (domain.BotUserBinding, error) {
	var config notificationBotRow
	err := r.locking(tx).Select("id").Take(&config, "id = ? AND project_id = ? AND config_version = ? AND enabled = ?",
		bot.ID, bot.ProjectID, bot.ConfigVersion, true).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return domain.BotUserBinding{}, ErrNotificationTargetUnverified
	}
	if err != nil {
		return domain.BotUserBinding{}, err
	}
	current, err := r.users.botBindingRow(tx, binding.ID)
	if errors.Is(err, gorm.ErrRecordNotFound) || (err == nil && (current.ConfigID != bot.ID || current.UserID <= 0 ||
		current.UserID != binding.UserID || !current.UpdatedAt.Equal(binding.UpdatedAt))) {
		return current, ErrNotificationTargetUnverified
	}
	if err != nil {
		return current, err
	}
	err = r.lockNotificationRecipientAccess(tx, bot.ProjectID, current.UserID)
	if errors.Is(err, ErrHubNoticeTarget) {
		return current, ErrNotificationTargetUnverified
	}
	return current, err
}
