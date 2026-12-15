package repo

import (
	"errors"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/schedulestore"
	"gorm.io/gorm"
)

func (r *CatalogRepo) ClaimScheduleJob(id, origin string, startedAt time.Time, check func(domain.ScheduleJob, time.Time) error) (domain.ScheduleJob, error) {
	var claimed domain.ScheduleJob
	projectID, err := r.scheduleWorkProject(id)
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return claimed, schedulestore.ErrNotFound
	}
	if err != nil {
		return claimed, err
	}
	err = r.DB.Transaction(func(tx *gorm.DB) error {
		if err := r.lockProjectForWork(tx, projectID); err != nil {
			return err
		}
		row, current, err := r.lockScheduleJob(tx, id)
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return schedulestore.ErrNotFound
		}
		if err != nil {
			return err
		}
		claimed = current
		if current.ProjectID != projectID {
			return schedulestore.ErrJobChanged
		}
		if check != nil {
			previousFinish, err := r.scheduleJobLastFinishedAt(tx, current)
			if err != nil {
				return err
			}
			if err := check(current, previousFinish); err != nil {
				return err
			}
		}
		if current.LastStatus == "running" {
			return schedulestore.ErrAlreadyRunning
		}
		claimed.LastRunAt, claimed.LastStatus, claimed.LastError = startedAt.UTC(), "running", ""
		claimed.LastDispatched, claimed.LastPulled = 0, 0
		claimed.LastAssistantMessage, claimed.NotificationResult, claimed.LastSessionID = "", "", ""
		claimed.LastTraceID = domain.NewTraceID()
		if err := r.writeScheduleJob(tx, row, current, &claimed); err != nil {
			return err
		}
		return writeScheduleJobExecution(tx, domain.NewScheduleJobExecution(claimed, origin))
	})
	return claimed, err
}

// Only cron uses completion as the lower bound. Reading the previous
// execution under the job lock keeps the same recurrence on another worker.
func (r *CatalogRepo) scheduleJobLastFinishedAt(tx *gorm.DB, job domain.ScheduleJob) (time.Time, error) {
	if strings.TrimSpace(job.Cron) == "" || job.LastTraceID == "" || job.LastStatus == "running" {
		return time.Time{}, nil
	}
	var row scheduleJobExecutionRow
	err := tx.Where("id = ?", domain.ScheduleJobExecutionID(job.LastTraceID)).First(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return time.Time{}, nil
	}
	if err != nil {
		return time.Time{}, err
	}
	var execution domain.ScheduleJobExecution
	if err := jsonUnmarshal(row.Payload, &execution); err != nil {
		return time.Time{}, err
	}
	if execution.FinishedAt == nil {
		return time.Time{}, nil
	}
	return *execution.FinishedAt, nil
}

// SaveScheduleJobRunSession is kept for callers using the legacy time fence.
func (r *CatalogRepo) SaveScheduleJobRunSession(id string, lastRunAt time.Time, sessionID string) error {
	return r.RecordScheduleJobSession(domain.ScheduleJob{ID: id, LastRunAt: lastRunAt}, "", sessionID)
}

func (r *CatalogRepo) RecordScheduleJobSession(job domain.ScheduleJob, executionID, sessionID string) error {
	return r.DB.Transaction(func(tx *gorm.DB) error {
		row, current, err := r.lockScheduleJob(tx, job.ID)
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		if !sameScheduleOccurrence(current, job) {
			return nil
		}
		if executionID != "" {
			if executionID != domain.ScheduleJobExecutionID(current.LastTraceID) {
				return schedulestore.ErrJobChanged
			}
			execution, err := r.lockRunningScheduleExecution(tx, executionID)
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return nil
			}
			if err != nil {
				return err
			}
			execution.SessionID = sessionID
			if err := writeScheduleJobExecution(tx, execution); err != nil {
				return err
			}
		}
		current.LastSessionID = sessionID
		if current.UsesFixedSession() {
			current.FixedSessionID = sessionID
		}
		return tx.Model(&row).Update("payload", mustJSON(current)).Error
	})
}

func sameScheduleOccurrence(current, previous domain.ScheduleJob) bool {
	return current.LastStatus == "running" &&
		current.LastRunAt.UnixMilli() == previous.LastRunAt.UnixMilli() &&
		(previous.LastTraceID == "" || current.LastTraceID == previous.LastTraceID)
}

// SaveScheduleJobResult is the compatibility entry point for callers
// without a history record.
func (r *CatalogRepo) SaveScheduleJobResult(job domain.ScheduleJob) error {
	return r.FinishScheduleJob(job, domain.ScheduleJobExecution{})
}

// FinishScheduleJob updates the job, its execution history and its notification
// outbox in one transaction. A late worker cannot recreate a deleted history.
func (r *CatalogRepo) FinishScheduleJob(result domain.ScheduleJob, execution domain.ScheduleJobExecution) error {
	return r.DB.Transaction(func(tx *gorm.DB) error {
		row, current, err := r.lockScheduleJob(tx, result.ID)
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		if !sameScheduleOccurrence(current, result) {
			return nil
		}
		if execution.ID != "" {
			if execution.ID != domain.ScheduleJobExecutionID(current.LastTraceID) ||
				execution.JobID != current.ID || execution.TraceID != current.LastTraceID {
				return schedulestore.ErrJobChanged
			}
			if _, err := r.lockRunningScheduleExecution(tx, execution.ID); err != nil {
				return err
			}
			if err := writeScheduleJobExecution(tx, execution); err != nil {
				return err
			}
		}
		return r.finishScheduleJob(tx, row, current, result)
	})
}

func (r *CatalogRepo) finishScheduleJob(tx *gorm.DB, row scheduleJobRow, current, result domain.ScheduleJob) error {
	current.LastStatus, current.LastError = result.LastStatus, result.LastError
	current.LastPulled, current.LastDispatched = result.LastPulled, result.LastDispatched
	current.LastAssistantMessage, current.NotificationResult = result.LastAssistantMessage, result.NotificationResult
	current.Blockers, current.LastSessionID = result.Blockers, result.LastSessionID
	// A config save meanwhile may have left fixed mode.
	if result.FixedSessionID != "" && current.UsesFixedSession() {
		current.FixedSessionID = result.FixedSessionID
	}
	current.UpdatedAt = time.Now().UTC()
	if err := tx.Model(&row).Updates(map[string]any{"payload": mustJSON(current), "updated_at": timePtr(current.UpdatedAt)}).Error; err != nil {
		return err
	}
	trigger := map[string]string{"success": "succeeded", "failed": "failed"}[result.LastStatus]
	if trigger == "" {
		return nil
	}
	content := current.NotificationResult
	if content == "" {
		content = current.LastAssistantMessage
	}
	return r.notifications.enqueueTaskNotifications(tx, "schedule_job", current.ID, current.ProjectID, current.Name, trigger, current.LastRunAt, current.NotificationSnapshot, content, current.LastError)
}

func (r *CatalogRepo) RecoverScheduleJobs(cutoff time.Time, reason string) error {
	for _, job := range r.ScheduleJobs() {
		if job.LastStatus != "running" || !job.LastRunAt.Before(cutoff) {
			continue
		}
		if err := r.recoverScheduleJob(job.ID, cutoff.UTC(), reason); err != nil {
			return err
		}
	}
	// Older releases could leave an execution running after saving the job.
	return r.FailRunningScheduleJobExecutions(cutoff, reason)
}

func (r *CatalogRepo) recoverScheduleJob(id string, cutoff time.Time, reason string) error {
	return r.DB.Transaction(func(tx *gorm.DB) error {
		row, current, err := r.lockScheduleJob(tx, id)
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		if current.LastStatus != "running" || !current.LastRunAt.Before(cutoff) {
			return nil
		}
		if current.LastTraceID != "" {
			execution, err := r.lockRunningScheduleExecution(tx, domain.ScheduleJobExecutionID(current.LastTraceID))
			if err == nil {
				interruptScheduleExecution(&execution, cutoff, reason)
				if err := writeScheduleJobExecution(tx, execution); err != nil {
					return err
				}
			} else if !errors.Is(err, gorm.ErrRecordNotFound) {
				return err
			}
		}
		result := current
		result.LastStatus, result.LastError = "failed", reason
		return r.finishScheduleJob(tx, row, current, result)
	})
}
