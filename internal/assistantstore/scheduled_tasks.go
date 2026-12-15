// SPDX-License-Identifier: GPL-3.0-only

package assistantstore

import (
	"strings"
	"time"

	"agentflow/internal/cronexpr"
	"agentflow/internal/domain"
)

type TaskTrigger bool

const (
	TaskManual    TaskTrigger = false
	TaskScheduled TaskTrigger = true

	TaskMinInterval = 60
	legacyTaskStale = 4 * time.Minute
)

// ScheduledTasks owns personal scheduled chat definitions and execution
// receipts. DueAssistantTasks supplies candidates. A claim must check the
// current definition, trigger and running lease before any execution starts.
type ScheduledTasks interface {
	AssistantTask(ownerID int64, id string) (domain.AssistantTask, bool)
	ListAssistantTasks(ownerID int64) []domain.AssistantTask
	SaveAssistantTaskDefinition(ownerID int64, task domain.AssistantTask) (domain.AssistantTask, error)
	DeleteAssistantTask(ownerID int64, id string) error
	DueAssistantTasks(now time.Time) ([]domain.AssistantTask, error)
	ClaimAssistantTask(ownerID int64, id string, now time.Time, trigger TaskTrigger) (domain.AssistantTask, bool, error)
	FinishAssistantTask(ownerID int64, result domain.AssistantTask) (bool, error)
}

// TaskClaimable applies the same trigger rules during discovery and while
// the store holds the write lock. Rows written before durable claim leases
// used the last-start timestamp to detect abandoned work.
func TaskClaimable(task domain.AssistantTask, leaseUntil, now time.Time, trigger TaskTrigger) bool {
	if task.LastStatus == "running" {
		if leaseUntil.IsZero() && !task.LastRunAt.IsZero() {
			leaseUntil = task.LastRunAt.Add(legacyTaskStale)
		}
		if now.Before(leaseUntil) {
			return false
		}
	}
	if trigger == TaskManual {
		return true
	}
	cron := strings.TrimSpace(task.Cron)
	if !task.Enabled || (cron == "" && task.IntervalSec < TaskMinInterval) {
		return false
	}
	if task.LastRunAt.IsZero() {
		return true
	}
	if cron != "" {
		next, err := cronexpr.Next(cron, task.LastRunAt)
		return err == nil && !next.After(now)
	}
	return now.Sub(task.LastRunAt) >= time.Duration(task.IntervalSec)*time.Second
}
