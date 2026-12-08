package repo

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strconv"
	"time"

	"agentflow/internal/domain"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

var (
	ErrNotificationActionConflict = errors.New("notification delivery request conflicts with the original input")
	ErrNotificationActionUnknown  = errors.New("notification delivery commit is unknown")
)

type notificationDeliveryReceipt struct {
	ID                 string    `gorm:"primaryKey;size:64"`
	DeliveryID         string    `gorm:"size:64;not null;index"`
	ActorID            int64     `gorm:"not null"`
	Action             string    `gorm:"size:16;not null;default:retry"`
	ExpectedGeneration int       `gorm:"not null"`
	CreatedAt          time.Time `gorm:"not null"`
}

// Preserve the table that holds receipts written before confirmations used it.
func (notificationDeliveryReceipt) TableName() string { return "notification_retry_receipts" }

// RetryNotificationWithReceipt replays an accepted retry without advancing a
// later generation. The receipt records the same commit that exposed the retry.
func (r *NotificationsRepo) RetryNotificationWithReceipt(ctx context.Context, projectID, id string,
	actorID int64, requestID string, expectedGeneration int,
) error {
	return r.notificationActionWithReceipt(ctx, projectID, id, actorID, requestID, expectedGeneration, "retry",
		func(tx *gorm.DB, now time.Time) error { return retryNotification(tx, projectID, id, now) })
}

// ConfirmNotificationReceivedWithReceipt binds a manual confirmation to the
// generation that the administrator inspected.
func (r *NotificationsRepo) ConfirmNotificationReceivedWithReceipt(ctx context.Context, projectID, id string,
	actorID int64, requestID string, expectedGeneration int,
) error {
	return r.notificationActionWithReceipt(ctx, projectID, id, actorID, requestID, expectedGeneration, "confirm",
		func(tx *gorm.DB, now time.Time) error {
			return confirmNotificationReceived(tx, projectID, id, actorID, now)
		})
}

func (r *NotificationsRepo) notificationActionWithReceipt(ctx context.Context, projectID, id string,
	actorID int64, requestID string, expectedGeneration int, action string, apply func(*gorm.DB, time.Time) error,
) error {
	key := sha256.Sum256([]byte(projectID + "\x00" + strconv.FormatInt(actorID, 10) + "\x00" + requestID))
	input := notificationDeliveryReceipt{ID: hex.EncodeToString(key[:]), DeliveryID: id, ActorID: actorID,
		ExpectedGeneration: expectedGeneration, Action: action}
	lookup := func(db *gorm.DB) (bool, error) {
		var prior notificationDeliveryReceipt
		if err := db.First(&prior, "id = ?", input.ID).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return false, nil
			}
			return false, err
		}
		if prior.DeliveryID != input.DeliveryID || prior.ActorID != input.ActorID || prior.Action != input.Action ||
			prior.ExpectedGeneration != input.ExpectedGeneration {
			return false, ErrNotificationActionConflict
		}
		return true, nil
	}
	db := r.DB.WithContext(ctx)
	commitAttempted := false
	err := db.Transaction(func(tx *gorm.DB) error {
		// Serialize the receipt lookup with all mutations of this delivery.
		q := tx.Select("id").Where("id = ? AND project_id = ?", id, projectID)
		if r.isMySQL() {
			q = q.Clauses(clause.Locking{Strength: "UPDATE"})
		}
		var row domain.NotificationDelivery
		if err := q.First(&row).Error; err != nil {
			return err
		}
		if found, err := lookup(tx); found || err != nil {
			return err
		}
		nowUS, err := r.dbNowUS(tx)
		if err != nil {
			return err
		}
		input.CreatedAt = time.UnixMicro(nowUS).UTC()
		if err := apply(tx.Where("delivery_generation = ?", expectedGeneration), input.CreatedAt); err != nil {
			return err
		}
		if err := tx.Create(&input).Error; err != nil {
			return err
		}
		commitAttempted = true
		return nil
	})
	if err == nil {
		return nil
	}
	// A competing use of the key or an interrupted commit can be resolved by
	// the original receipt. A confirmed rollback leaves no receipt to replay.
	if found, lookupErr := lookup(db); found || errors.Is(lookupErr, ErrNotificationActionConflict) {
		return lookupErr
	}
	if commitAttempted {
		return errors.Join(ErrNotificationActionUnknown, err)
	}
	return err
}
