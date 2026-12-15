// SPDX-License-Identifier: GPL-3.0-only

package repo

import (
	"errors"
	"time"

	"agentflow/internal/assistantstore"
	"agentflow/internal/domain"
	"gorm.io/gorm"
)

var _ assistantstore.ScheduledTasks = (*AssistantRepo)(nil)

// Allow execution its full timeout before another API can take over a claim.
// A margin covers the interval between claiming and starting the chat turn.
const assistantTaskLease = time.Duration(domain.DefaultScheduleTimeoutMinutes)*time.Minute + time.Minute

func (r *AssistantRepo) DueAssistantTasks(now time.Time) ([]domain.AssistantTask, error) {
	var rows []assistantTaskRow
	if err := r.DB.Where("enabled = ?", 1).Find(&rows).Error; err != nil {
		return nil, err
	}
	due := make([]domain.AssistantTask, 0, len(rows))
	for _, row := range rows {
		task, leaseUntil := decodeAssistantTaskState(row)
		if assistantstore.TaskClaimable(task, leaseUntil, now, assistantstore.TaskScheduled) {
			due = append(due, task)
		}
	}
	return due, nil
}

func (r *AssistantRepo) ClaimAssistantTask(ownerID int64, id string, now time.Time, trigger assistantstore.TaskTrigger) (domain.AssistantTask, bool, error) {
	id = assistantRecordID(id)
	if ownerID <= 0 || id == "" || now.IsZero() {
		return domain.AssistantTask{}, false, nil
	}
	var claimed domain.AssistantTask
	err := r.DB.Transaction(func(tx *gorm.DB) error {
		var row assistantTaskRow
		err := r.locking(tx).Where("id = ? AND user_id = ?", id, ownerID).Take(&row).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		task, leaseUntil := decodeAssistantTaskState(row)
		if !assistantstore.TaskClaimable(task, leaseUntil, now, trigger) {
			return nil
		}

		// The start is also the receipt fence and notification deduplication
		// key. Even immediate manual runs must have distinct millisecond IDs.
		at := now.UTC()
		if at.UnixMilli() <= task.LastRunAt.UnixMilli() {
			at = time.UnixMilli(task.LastRunAt.UnixMilli() + 1).UTC()
		}
		task.LastRunAt, task.UpdatedAt = at, now.UTC()
		task.LastStatus, task.LastError, task.NotificationResult = "running", "", ""
		task.NotificationSnapshot = domain.CloneNotificationBindings(task.Notifications)
		if err := tx.Model(&row).Updates(map[string]any{
			"last_run_at": timePtr(at),
			"updated_at":  timePtr(task.UpdatedAt),
			"payload":     encodeAssistantTask(task, at.Add(assistantTaskLease)),
		}).Error; err != nil {
			return err
		}
		claimed = task
		return nil
	})
	if err != nil {
		return domain.AssistantTask{}, false, err
	}
	return claimed, claimed.ID != "", nil
}

// SaveAssistantTaskResult retains the legacy repository entry point.
func (r *AssistantRepo) SaveAssistantTaskResult(userID int64, result domain.AssistantTask) error {
	_, err := r.FinishAssistantTask(userID, result)
	return err
}

// FinishAssistantTask publishes runtime fields and the notification outbox in
// one commit. A deleted task, replaced claim or repeated result is a no-op.
func (r *AssistantRepo) FinishAssistantTask(ownerID int64, result domain.AssistantTask) (bool, error) {
	var finished bool
	err := r.DB.Transaction(func(tx *gorm.DB) error {
		var row assistantTaskRow
		err := r.locking(tx).Where("id = ? AND user_id = ?", result.ID, ownerID).Take(&row).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		current, leaseUntil := decodeAssistantTaskState(row)
		sameAttempt := current.LastRunAt.Equal(result.LastRunAt)
		if leaseUntil.IsZero() {
			// A legacy caller may have read a date from a SQL column whose
			// precision differs from its equivalent JSON timestamp.
			sameAttempt = current.LastRunAt.UnixMilli() == result.LastRunAt.UnixMilli()
		}
		if !sameAttempt {
			return nil
		}
		trigger, content, complete := assistantTaskCompletion(current, result)
		if !complete {
			return nil
		}
		current.LastStatus = result.LastStatus
		current.LastError = result.LastError
		current.LastMessage = result.LastMessage
		current.NotificationResult = result.NotificationResult
		current.SessionID = result.SessionID
		current.UpdatedAt = time.Now().UTC()
		if err := tx.Model(&row).Updates(map[string]any{
			"payload":    encodeAssistantTask(current, time.Time{}),
			"updated_at": timePtr(current.UpdatedAt),
		}).Error; err != nil {
			return err
		}
		if err := r.notifications.enqueueTaskNotifications(tx, "assistant_task", current.ID, current.ProjectID, current.Name, trigger, current.LastRunAt, current.NotificationSnapshot, content, current.LastError); err != nil {
			return err
		}
		finished = true
		return nil
	})
	return finished && err == nil, err
}
