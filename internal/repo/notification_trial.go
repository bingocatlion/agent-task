package repo

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"time"

	"agentflow/internal/domain"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

var ErrNotificationTrialSuperseded = errors.New("试发记录已由另一发送流程接管")
var ErrNotificationTrialConflict = errors.New("该请求 ID 已用于其他试发参数")

type PushTrialRequest struct {
	ActorID   int64
	RequestID string
	Action    string
}

type PushTrialReceipt struct {
	Outcome      string          `json:"outcome"`
	Detail       string          `json:"detail,omitempty"`
	ProviderCode int             `json:"providerCode,omitempty"`
	Target       *domain.BotChat `json:"target,omitempty"`
}

// ReservePushTrial gives only the first committed request a provider call.
// Later calls read that generation's receipt, even after a manual resend.
func (r *NotificationsRepo) ReservePushTrial(ctx context.Context, item domain.NotificationDelivery, bot domain.NotificationBot,
	binding domain.BotUserBinding, request PushTrialRequest,
) (domain.NotificationDelivery, bool, error) {
	item.ID = hexSHA256(strings.Join([]string{"push-trial", bot.ProjectID, bot.ID,
		strconv.FormatInt(request.ActorID, 10), request.RequestID}, "\x00"))
	item.SourceType = domain.NotificationSourcePushTrial
	item.DeliveryGeneration = 1
	item.TrialFingerprint = hexSHA256(strings.Join([]string{request.Action, item.TargetID, binding.ID,
		strconv.FormatInt(binding.UserID, 10), binding.UpdatedAt.UTC().Format(time.RFC3339Nano),
		strconv.FormatInt(bot.ConfigVersion, 10)}, "\x00"))
	var saved domain.NotificationDelivery
	err := r.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := r.stampImmediateNotification(tx, &item); err != nil {
			return err
		}
		until := item.CreatedAt.Add(notificationClaimDuration)
		item.LeaseUntil = &until
		if err := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&item).Error; err != nil {
			return err
		}
		if err := r.locking(tx).Take(&saved, "id = ? AND source_type = ?", item.ID, item.SourceType).Error; err != nil {
			return err
		}
		if saved.TrialFingerprint != item.TrialFingerprint {
			return ErrNotificationTrialConflict
		}
		return nil
	})
	return saved, err == nil && saved.LeaseToken == item.LeaseToken, err
}

func isOriginalPushTrial(item domain.NotificationDelivery) bool {
	return item.SourceType == domain.NotificationSourcePushTrial && item.DeliveryGeneration == 1
}

// A configuration stop owns the same bot lock as the send intent. A claim
// without an intent is known unsent, while an in-flight result stays unknown.
func stopOriginalPushTrials(tx *gorm.DB, botID, beforeSend, afterIntent string) error {
	before := string(mustJSON(PushTrialReceipt{Outcome: "not_delivered", Detail: beforeSend}))
	after := string(mustJSON(PushTrialReceipt{Outcome: "unknown", Detail: afterIntent}))
	const byIntent = "CASE WHEN send_started_at_us = 0 THEN ? ELSE ? END"
	return tx.Model(&domain.NotificationDelivery{}).
		Where("bot_id = ? AND source_type = ? AND delivery_generation = ? AND status = ?", botID, domain.NotificationSourcePushTrial, 1, "sending").
		Updates(map[string]any{
			"status":        gorm.Expr(byIntent, "cancelled", "send_unknown"),
			"last_error":    gorm.Expr(byIntent, beforeSend, afterIntent),
			"trial_receipt": gorm.Expr(byIntent, before, after),
			"lease_token":   "",
			"lease_until":   nil,
		}).Error
}

// FinishUnverifiedPushTrial records a known refusal or an uncertain send.
// An expired test claim is settled here without another provider call.
func (r *NotificationsRepo) FinishUnverifiedPushTrial(ctx context.Context, item domain.NotificationDelivery,
	status, outcome, detail string,
) error {
	_, err := r.FinishPushTrial(ctx, item, status, PushTrialReceipt{Outcome: outcome, Detail: detail})
	return err
}

// FinishPushTrial settles the original claim with its replayable HTTP result.
func (r *NotificationsRepo) FinishPushTrial(ctx context.Context, item domain.NotificationDelivery,
	status string, receipt PushTrialReceipt,
) (PushTrialReceipt, error) {
	if !isOriginalPushTrial(item) {
		return PushTrialReceipt{}, ErrNotificationTrialSuperseded
	}
	db := r.DB.WithContext(ctx)
	nowUS, err := r.dbNowUS(db)
	if err != nil {
		return PushTrialReceipt{}, err
	}
	now := time.UnixMicro(nowUS).UTC()
	receipt.Detail = truncateBotDetail(receipt.Detail)
	updates := notificationPushUpdates(NotificationPushResult{Status: status, Detail: receipt.Detail, Next: now}, now)
	updates["trial_receipt"] = string(mustJSON(receipt))
	result := db.Model(&domain.NotificationDelivery{}).
		Where("id = ? AND source_type = ? AND status = ? AND lease_token = ? AND delivery_generation = ?",
			item.ID, domain.NotificationSourcePushTrial, "sending", item.LeaseToken, item.DeliveryGeneration).
		Where("send_key = ? AND send_started_at_us = ?", item.SendKey, item.SendStartedAtUS).Updates(updates)
	if result.Error != nil {
		return PushTrialReceipt{}, result.Error
	}
	if result.RowsAffected != 1 {
		return PushTrialReceipt{}, ErrNotificationTrialSuperseded
	}
	return receipt, nil
}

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
		if isOriginalPushTrial(item) {
			receipt := PushTrialReceipt{Outcome: "target_changed"}
			if !targetChanged {
				receipt = PushTrialReceipt{Outcome: "delivered", Target: &domain.BotChat{
					ID: item.TargetID, Name: item.TargetName, Type: item.TargetType, VerifiedAt: &sentAt,
				}}
			}
			updates["trial_receipt"] = string(mustJSON(receipt))
		}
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
