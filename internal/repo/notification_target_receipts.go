package repo

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"time"

	"agentflow/internal/domain"
	"gorm.io/gorm"
)

type notificationBotTargetReceipt struct {
	ID          string `gorm:"primaryKey;size:64"`
	BotID       string `gorm:"size:191;not null;index"`
	Fingerprint string `gorm:"size:64;not null"`
	Response    []byte `gorm:"type:json;not null"`
}

func (notificationBotTargetReceipt) TableName() string { return "notification_bot_target_receipts" }

func notificationTargetReceipt(bot domain.NotificationBot, request PushTrialRequest, fingerprint string) notificationBotTargetReceipt {
	return notificationBotTargetReceipt{
		ID: hexSHA256(strings.Join([]string{"save-target", bot.ProjectID, bot.ID,
			strconv.FormatInt(request.ActorID, 10), request.RequestID}, "\x00")),
		BotID: bot.ID, Fingerprint: fingerprint,
	}
}

func readNotificationTargetReceipt(db *gorm.DB, key notificationBotTargetReceipt) (domain.NotificationBot, bool, error) {
	var receipt notificationBotTargetReceipt
	err := db.Take(&receipt, "id = ? AND bot_id = ?", key.ID, key.BotID).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return domain.NotificationBot{}, false, nil
	}
	var response domain.NotificationBot
	if err != nil {
		return response, false, err
	}
	if receipt.Fingerprint != key.Fingerprint {
		return response, false, ErrNotificationActionConflict
	}
	err = json.Unmarshal(receipt.Response, &response)
	return response, err == nil, err
}

// NotificationTargetReceipt reads the committed response before the caller
// contacts the channel or checks the current configuration version.
func (r *NotificationsRepo) NotificationTargetReceipt(ctx context.Context, bot domain.NotificationBot, request PushTrialRequest,
	fingerprint string,
) (domain.NotificationBot, bool, error) {
	return readNotificationTargetReceipt(r.DB.WithContext(ctx), notificationTargetReceipt(bot, request, fingerprint))
}

// SaveNotificationTargetWithReceipt commits the new configuration, queued
// delivery updates and exact response together. The caller has already
// validated the request and performed any keyed trial.
func (r *NotificationsRepo) SaveNotificationTargetWithReceipt(ctx context.Context, bot domain.NotificationBot, expectedVersion int64,
	targetAction *string, request PushTrialRequest, fingerprint string,
) (domain.NotificationBot, error) {
	input := notificationTargetReceipt(bot, request, fingerprint)
	db := r.DB.WithContext(ctx)
	var response domain.NotificationBot
	err := retryBotDeadlock(func() error {
		commitAttempted := false
		err := db.Transaction(func(tx *gorm.DB) error {
			var current notificationBotRow
			if err := r.locking(tx).Select("id", "config_version").Take(&current, "id = ? AND project_id = ?", bot.ID, bot.ProjectID).Error; err != nil {
				return err
			}
			// Recheck after taking the lock. A duplicate may have waited for
			// the first call to commit its receipt under this same lock.
			if prior, found, err := readNotificationTargetReceipt(tx, input); found || err != nil {
				response = prior
				return err
			}
			if current.ConfigVersion != expectedVersion {
				return ErrBotConfigChanged
			}
			if targetAction != nil {
				if bot.Target == nil || bot.Target.ID == "" {
					return ErrNotificationTargetUnverified
				}
				binding, err := r.users.botBindingRow(tx, botIdentityID(bot.IdentityScope(), bot.Target.ID))
				if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
					return err
				}
				if binding.ConfigID != bot.ID || binding.UserID <= 0 || binding.TargetVerifiedAt == nil {
					return ErrNotificationTargetUnverified
				}
				if err := r.lockNotificationRecipientAccess(tx, bot.ProjectID, binding.UserID); err != nil {
					if errors.Is(err, ErrHubNoticeTarget) {
						return ErrNotificationTargetUnverified
					}
					return err
				}
				target := *bot.Target
				target.VerifiedAt = binding.TargetVerifiedAt
				bot.Target = &target
			}
			response = bot
			if err := r.writeNotificationBot(tx, &response, "", &expectedVersion, targetAction); err != nil {
				return err
			}
			receipt := input
			receipt.Response = mustJSON(response)
			if err := tx.Create(&receipt).Error; err != nil {
				return err
			}
			commitAttempted = true
			return nil
		})
		if err == nil || !commitAttempted {
			return err
		}
		verifyCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer cancel()
		if prior, found, lookupErr := readNotificationTargetReceipt(r.DB.WithContext(verifyCtx), input); found || errors.Is(lookupErr, ErrNotificationActionConflict) {
			response = prior
			return lookupErr
		}
		return errors.Join(ErrNotificationActionUnknown, err)
	})
	if err != nil {
		return domain.NotificationBot{}, err
	}
	return response, nil
}
