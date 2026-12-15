// SPDX-License-Identifier: GPL-3.0-only
package repo

import (
	"context"
	"errors"
	"regexp"
	"strconv"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/notificationstore"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

var (
	ErrHubNoticeEvent             = notificationstore.ErrHubNoticeEvent
	ErrHubNoticeTarget            = notificationstore.ErrHubNoticeTarget
	ErrHubNoticeConflict          = notificationstore.ErrHubNoticeConflict
	ErrHubNoticeLease             = errors.New("Hub notification lease expired before send")
	ErrHubNoticeReceiptSuperseded = errors.New("Hub notification receipt no longer matches the current send")
	hubNoticeCoordinate           = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$`)
)

// lockNotificationTarget orders the send intent against changes to the bot configuration.
func (r *NotificationsRepo) lockNotificationTarget(tx *gorm.DB, item domain.NotificationDelivery, expectedVersion *int64) error {
	var current notificationBotRow
	query := r.locking(tx).Where("id = ? AND project_id = ?", item.BotID, item.ProjectID)
	if expectedVersion != nil {
		query = query.Where("config_version = ?", *expectedVersion)
	}
	err := query.First(&current).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return ErrHubNoticeTarget
	}
	if err != nil {
		return err
	}
	bot, err := current.bot()
	if err != nil {
		return err
	}
	if !bot.Enabled || bot.Target == nil || bot.Target.ID != item.TargetID || bot.Target.Type != item.TargetType {
		return ErrHubNoticeTarget
	}
	if bot.ChannelKind() != domain.BotChannelWeCom {
		return r.lockHubPushRecipient(tx, bot, item.TargetID)
	}
	return nil
}

// Use locking reads so an already committed unbind or permission removal
// cannot be missed by the transaction that records the send intent.
func (r *NotificationsRepo) lockHubPushRecipient(tx *gorm.DB, bot domain.NotificationBot, sender string) error {
	if bot.TenantState != domain.BotTenantLocked {
		return ErrHubNoticeTarget
	}
	binding, err := r.users.botBindingRow(tx, botIdentityID(bot.IdentityScope(), sender))
	if err != nil {
		return hubRecipientLookupError(err)
	}
	if binding.ConfigID != bot.ID || binding.UserID <= 0 || binding.TargetVerifiedAt == nil {
		return ErrHubNoticeTarget
	}
	return r.lockNotificationRecipientAccess(tx, bot.ProjectID, binding.UserID)
}

func (r *NotificationsRepo) lockNotificationRecipientAccess(tx *gorm.DB, projectID string, userID int64) error {
	var user userRow
	if err := r.locking(tx).Select("id", "login_name", "platform_role").Take(&user, "id = ?", userID).Error; err != nil {
		return hubRecipientLookupError(err)
	}
	var project projectRow
	if err := r.locking(tx).Select("id", "owner_user_id").Take(&project, "id = ?", projectID).Error; err != nil {
		return hubRecipientLookupError(err)
	}
	if (project.OwnerUserID != nil && *project.OwnerUserID == user.ID) || IsAllowlistedPlatformAdmin(user.LoginName) ||
		domain.IsPlatformAdmin(domain.User{PlatformRole: user.PlatformRole}) {
		return nil
	}
	var member projectMemberRow
	return hubRecipientLookupError(r.locking(tx).Take(&member, "project_id = ? AND user_id = ?", project.ID, user.ID).Error)
}

func hubRecipientLookupError(err error) error {
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return ErrHubNoticeTarget
	}
	return err
}

// RecordHubNotificationReceipt records a successful provider response for the
// exact send intent. It also accepts a late receipt if recovery already moved
// that same send to send_unknown. An active replacement or manual resend keeps
// its own receipt and lease.
func (r *NotificationsRepo) RecordHubNotificationReceipt(ctx context.Context, item domain.NotificationDelivery, messageID string, sentAt time.Time) error {
	if item.SourceType != domain.NotificationSourceHub || item.SendKey == "" || item.SendStartedAtUS <= 0 || item.DeliveryGeneration <= 0 {
		return ErrHubNoticeReceiptSuperseded
	}
	matchIntent := func(db *gorm.DB) *gorm.DB {
		return db.Where("id = ? AND source_type = ? AND target_id = ? AND target_type = ?", item.ID, item.SourceType, item.TargetID, item.TargetType).
			Where("send_key = ? AND delivery_generation = ? AND send_started_at_us = ?", item.SendKey, item.DeliveryGeneration, item.SendStartedAtUS)
	}
	db := r.DB.WithContext(ctx)
	updates := notificationPushUpdates(NotificationPushResult{Status: "sent", Next: sentAt, PlatformMessageID: messageID}, sentAt)
	result := matchIntent(db.Model(&domain.NotificationDelivery{})).
		Where("((status = ? AND lease_token = ?) OR status = ?)", "sending", item.LeaseToken, "send_unknown").Updates(updates)
	if result.Error != nil || result.RowsAffected != 0 {
		return result.Error
	}
	var row domain.NotificationDelivery
	err := matchIntent(db.Select("status", "receipt_source", "platform_message_id", "sent_at")).Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return ErrHubNoticeReceiptSuperseded
	}
	if err != nil {
		return err
	}
	if row.Status != "sent" || row.ReceiptSource != "platform" || row.PlatformMessageID != messageID || row.SentAt == nil {
		return ErrHubNoticeReceiptSuperseded
	}
	return nil
}

func hubNoticeDeliveryID(platformProject, botID string, notice domain.HubEventNotice) (string, error) {
	if !hubNoticeCoordinate.MatchString(notice.Source) || !hubNoticeCoordinate.MatchString(notice.Project) || notice.Cursor <= 0 {
		return "", ErrHubNoticeEvent
	}
	return hexSHA256(strings.Join([]string{
		domain.NotificationSourceHub, platformProject, botID, notice.Source, notice.Project, strconv.FormatInt(notice.Cursor, 10),
	}, "\x00")), nil
}

// Keep the legacy methods' GORM errors for existing repository callers.
func (r *NotificationsRepo) EnqueueHubNotice(ctx context.Context, projectID, botID string, notice domain.HubEventNotice) (domain.NotificationDelivery, error) {
	delivery, err := r.QueueHubEventNotice(ctx, projectID, botID, notice)
	switch {
	case errors.Is(err, gorm.ErrRecordNotFound):
		return delivery, notificationstore.ErrHubNoticeNotFound
	case errors.Is(err, ErrNotificationActionUnknown):
		return delivery, notificationstore.ErrDeliveryActionUnknown
	}
	return delivery, err
}

func (r *NotificationsRepo) LookupHubNoticeReceipt(ctx context.Context, projectID, botID string, notice domain.HubEventNotice) (domain.NotificationDelivery, error) {
	delivery, err := r.HubEventNoticeReceipt(ctx, projectID, botID, notice)
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return delivery, notificationstore.ErrHubNoticeNotFound
	}
	return delivery, err
}

// HubEventNoticeReceipt reads an existing receipt, including after retention
// has scrubbed its source and recipient metadata.
func (r *NotificationsRepo) HubEventNoticeReceipt(ctx context.Context, platformProject, botID string, notice domain.HubEventNotice) (domain.NotificationDelivery, error) {
	var delivery domain.NotificationDelivery
	id, err := hubNoticeDeliveryID(platformProject, botID, notice)
	if err != nil {
		return delivery, err
	}
	err = r.DB.WithContext(ctx).Take(&delivery, "id = ? AND project_id = ? AND bot_id = ? AND source_type = ?",
		id, platformProject, botID, domain.NotificationSourceHub).Error
	return delivery, err
}

// QueueHubEventNotice saves one delivery per destination and Hub event cursor.
// Retries return the original receipt even after delivery or target changes.
func (r *NotificationsRepo) QueueHubEventNotice(ctx context.Context, platformProject, botID string, notice domain.HubEventNotice) (domain.NotificationDelivery, error) {
	var delivery domain.NotificationDelivery
	var eventType, content string
	switch {
	case notice.Kind == "task_handoff" && notice.Status == "review":
		eventType, content = "hub_review_requested", "Mantis Hub 有 1 项任务待审核。"
	case notice.Kind == "lease_expired" && notice.Status == "todo":
		eventType, content = "hub_lease_expired", "Mantis Hub 有 1 项任务在租约到期后可重新领取。"
	case notice.Kind == "lease_expired" && notice.Status == "blocked":
		eventType, content = "hub_lease_blocked", "Mantis Hub 有 1 项任务在租约到期后需要人工处理。"
	case notice.Kind == "registration_pending" && notice.Status == "pending":
		eventType, content = "hub_registration_pending", "Mantis Hub 有 1 项 Agent 注册待审核。"
	default:
		return delivery, ErrHubNoticeEvent
	}
	deliveryID, err := hubNoticeDeliveryID(platformProject, botID, notice)
	if err != nil {
		return delivery, err
	}
	db := r.DB.WithContext(ctx)
	// Read a committed receipt without taking the bot write lock. Use the
	// same lookup to reconcile a lost commit acknowledgement.
	lookup := func(db *gorm.DB) (domain.NotificationDelivery, error) {
		var saved domain.NotificationDelivery
		botExists := db.Model(&notificationBotRow{}).Select("1").Where("id = ? AND project_id = ?", botID, platformProject)
		err := db.Where("id = ? AND project_id = ? AND bot_id = ? AND source_type = ?",
			deliveryID, platformProject, botID, domain.NotificationSourceHub).
			Where("EXISTS (?)", botExists).Take(&saved).Error
		if err == nil && saved.EventType != eventType {
			return domain.NotificationDelivery{}, ErrHubNoticeConflict
		}
		return saved, err
	}
	if saved, readErr := lookup(db); !errors.Is(readErr, gorm.ErrRecordNotFound) {
		return saved, readErr
	}
	commitAttempted := false
	err = db.Transaction(func(tx *gorm.DB) (writeErr error) {
		defer func() { commitAttempted = writeErr == nil }()
		var row notificationBotRow
		if err := r.locking(tx).First(&row, "id = ? AND project_id = ?", botID, platformProject).Error; err != nil {
			return err
		}
		if row.ID != botID || row.ProjectID != platformProject {
			return gorm.ErrRecordNotFound
		}

		err := r.locking(tx).First(&delivery, "id = ?", deliveryID).Error
		if err == nil {
			if delivery.EventType != eventType {
				return ErrHubNoticeConflict
			}
			return nil
		}
		if !errors.Is(err, gorm.ErrRecordNotFound) {
			return err
		}

		bot, err := row.bot()
		if err != nil {
			return err
		}
		if !bot.Enabled || !bot.SecretConfigured || bot.Target == nil || bot.Target.ID == "" {
			return ErrHubNoticeTarget
		}
		nowUS, err := r.dbNowUS(tx)
		if err != nil {
			return err
		}
		now := time.UnixMicro(nowUS).UTC()
		delivery = domain.NotificationDelivery{
			ID: deliveryID, ProjectID: platformProject, BotID: botID,
			SourceType: domain.NotificationSourceHub, SourceID: notice.Source, SourceName: notice.Project,
			ContentSource: "hub", EventType: eventType, Content: content,
			TargetID: bot.Target.ID, TargetType: bot.Target.Type, TargetName: bot.Target.Name,
			Status: "pending", CreatedAt: now, NextAttemptAt: now,
		}
		// MySQL takes a bot row lock. SQLite can return BUSY to a competing
		// writer, which can retry with the same cursor.
		result := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&delivery)
		if result.Error != nil {
			return result.Error
		}
		if result.RowsAffected == 0 {
			if err := r.locking(tx).First(&delivery, "id = ?", deliveryID).Error; err != nil {
				return err
			}
			if delivery.EventType != eventType {
				return ErrHubNoticeConflict
			}
		}
		return nil
	})
	if err == nil {
		return delivery, nil
	}
	if !commitAttempted {
		return domain.NotificationDelivery{}, err
	}
	if ctx.Err() == nil {
		verifyCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		if saved, readErr := lookup(r.DB.WithContext(verifyCtx)); readErr == nil || errors.Is(readErr, ErrHubNoticeConflict) {
			return saved, readErr
		}
	}
	return domain.NotificationDelivery{}, errors.Join(ErrNotificationActionUnknown, err)
}
