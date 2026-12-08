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
	ErrNotificationRetryConflict = errors.New("notification retry request conflicts with the original input")
	ErrNotificationRetryUnknown  = errors.New("notification retry commit is unknown")
)

type notificationRetryReceipt struct {
	ID                 string    `gorm:"primaryKey;size:64"`
	DeliveryID         string    `gorm:"size:64;not null;index"`
	ActorID            int64     `gorm:"not null"`
	ExpectedGeneration int       `gorm:"not null"`
	CreatedAt          time.Time `gorm:"not null"`
}

func (notificationRetryReceipt) TableName() string { return "notification_retry_receipts" }

// RetryNotificationWithReceipt replays an accepted retry without advancing a
// later generation. The receipt records the same commit that exposed the retry.
func (r *NotificationsRepo) RetryNotificationWithReceipt(ctx context.Context, projectID, id string,
	actorID int64, requestID string, expectedGeneration int,
) error {
	key := sha256.Sum256([]byte(projectID + "\x00" + strconv.FormatInt(actorID, 10) + "\x00" + requestID))
	input := notificationRetryReceipt{ID: hex.EncodeToString(key[:]), DeliveryID: id, ActorID: actorID,
		ExpectedGeneration: expectedGeneration}
	lookup := func(db *gorm.DB) (bool, error) {
		var prior notificationRetryReceipt
		if err := db.First(&prior, "id = ?", input.ID).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return false, nil
			}
			return false, err
		}
		if prior.DeliveryID != input.DeliveryID || prior.ActorID != input.ActorID ||
			prior.ExpectedGeneration != input.ExpectedGeneration {
			return false, ErrNotificationRetryConflict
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
		if err := retryNotification(tx.Where("delivery_generation = ?", expectedGeneration), projectID, id, input.CreatedAt); err != nil {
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
	if found, lookupErr := lookup(db); found || errors.Is(lookupErr, ErrNotificationRetryConflict) {
		return lookupErr
	}
	if commitAttempted {
		return errors.Join(ErrNotificationRetryUnknown, err)
	}
	return err
}
