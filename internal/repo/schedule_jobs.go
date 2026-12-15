package repo

import (
	"encoding/json"
	"errors"
	"sort"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/schedulestore"
	"gorm.io/gorm"
)

var _ schedulestore.Store = (*CatalogRepo)(nil)

func (r *CatalogRepo) ScheduleJobs() []domain.ScheduleJob {
	out := payloadList[domain.ScheduleJob](r.DB, "schedule_jobs", "")
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func (r *CatalogRepo) ScheduleJob(id string) (domain.ScheduleJob, bool) {
	return payloadOne[domain.ScheduleJob](r.DB, "schedule_jobs", id)
}

func (r *CatalogRepo) PutScheduleJob(job domain.ScheduleJob) error {
	return r.DB.Transaction(func(tx *gorm.DB) error {
		if job.Enabled {
			if err := r.lockProjectForWork(tx, job.ProjectID); err != nil {
				return err
			}
		}
		row, prior, err := r.lockScheduleJob(tx, job.ID)
		if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
			return err
		}
		return r.writeScheduleJob(tx, row, prior, &job)
	})
}

func (r *CatalogRepo) lockScheduleJob(tx *gorm.DB, id string) (scheduleJobRow, domain.ScheduleJob, error) {
	var row scheduleJobRow
	var job domain.ScheduleJob
	if err := r.locking(tx).Where("id = ?", id).First(&row).Error; err != nil {
		return row, job, err
	}
	err := json.Unmarshal(row.Payload, &job)
	return row, job, err
}

func (r *CatalogRepo) writeScheduleJob(tx *gorm.DB, row scheduleJobRow, old domain.ScheduleJob, v *domain.ScheduleJob) error {
	if !(old.LastStatus == "running" && v.LastStatus != "running") {
		if err := r.notifications.validateNotificationBindings(tx, v.ProjectID, v.Notifications, true); err != nil {
			return err
		}
	}
	now := time.Now().UTC()
	if old.ID != "" {
		v.CreatedAt = old.CreatedAt
	} else {
		v.CreatedAt = now
	}
	v.UpdatedAt = now
	if strings.TrimSpace(v.Cron) == "" && v.IntervalSec < 30 {
		v.IntervalSec = 30
	}
	v.NotificationSnapshot = domain.CloneNotificationBindings(old.NotificationSnapshot)
	if v.LastStatus == "running" && (old.LastStatus != "running" || old.LastRunAt.UnixMilli() != v.LastRunAt.UnixMilli()) {
		v.NotificationSnapshot = domain.CloneNotificationBindings(v.Notifications)
	}
	enabled := 0
	if v.Enabled {
		enabled = 1
	}
	values := map[string]any{"id": v.ID, "name": v.Name, "enabled": enabled, "payload": mustJSON(*v), "updated_at": timePtr(v.UpdatedAt)}
	db := tx.Table("schedule_jobs")
	if old.ID == "" {
		if err := db.Create(values).Error; err != nil {
			return err
		}
	} else if err := tx.Model(&row).Updates(values).Error; err != nil {
		return err
	}
	trigger := map[string]string{"success": "succeeded", "failed": "failed"}[v.LastStatus]
	if old.ID != "" && old.LastStatus == "running" && trigger != "" && !v.LastRunAt.IsZero() {
		result := v.NotificationResult
		if result == "" {
			result = v.LastAssistantMessage
		}
		return r.notifications.enqueueTaskNotifications(tx, "schedule_job", v.ID, v.ProjectID, v.Name, trigger, v.LastRunAt, old.NotificationSnapshot, result, v.LastError)
	}
	return nil
}

// SetScheduleJobEnabled is the compatibility entry point for direct callers.
func (r *CatalogRepo) SetScheduleJobEnabled(id string, enabled bool) (domain.ScheduleJob, error) {
	return r.setScheduleJobEnabled(id, enabled, nil)
}

func (r *CatalogRepo) SetScheduleJobEnabledFor(previous domain.ScheduleJob, enabled bool) (domain.ScheduleJob, error) {
	return r.setScheduleJobEnabled(previous.ID, enabled, func(current domain.ScheduleJob) bool {
		return schedulestore.SameScope(previous, current)
	})
}

func (r *CatalogRepo) setScheduleJobEnabled(id string, enabled bool, check func(domain.ScheduleJob) bool) (domain.ScheduleJob, error) {
	var job domain.ScheduleJob
	var projectID string
	if enabled {
		var err error
		projectID, err = r.scheduleWorkProject(id)
		if err != nil {
			return job, err
		}
	}
	err := r.DB.Transaction(func(tx *gorm.DB) error {
		if enabled {
			if err := r.lockProjectForWork(tx, projectID); err != nil {
				return err
			}
		}
		row, current, err := r.lockScheduleJob(tx, id)
		if err != nil {
			return err
		}
		if (enabled && current.ProjectID != projectID) || (check != nil && !check(current)) {
			return schedulestore.ErrJobChanged
		}
		job = current
		job.Enabled, job.UpdatedAt = enabled, time.Now().UTC()
		flag := 0
		if enabled {
			flag = 1
		}
		return tx.Model(&row).Updates(map[string]any{"enabled": flag, "payload": mustJSON(job), "updated_at": timePtr(job.UpdatedAt)}).Error
	})
	return job, err
}

var ErrScheduleJobChanged = schedulestore.ErrJobChanged

// DisableScheduleJob checks the full stop guard against the same locked row.
func (r *CatalogRepo) DisableScheduleJob(id string, check func(domain.ScheduleJob) bool) (domain.ScheduleJob, error) {
	job, err := r.setScheduleJobEnabled(id, false, check)
	if errors.Is(err, gorm.ErrRecordNotFound) {
		err = schedulestore.ErrJobChanged
	}
	return job, err
}

func (r *CatalogRepo) DeleteScheduleJob(id string) error {
	return r.deleteScheduleJob(id, nil)
}

func (r *CatalogRepo) DeleteScheduleJobFor(previous domain.ScheduleJob) error {
	return r.deleteScheduleJob(previous.ID, &previous)
}

func (r *CatalogRepo) deleteScheduleJob(id string, previous *domain.ScheduleJob) error {
	return r.DB.Transaction(func(tx *gorm.DB) error {
		_, current, err := r.lockScheduleJob(tx, id)
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return schedulestore.ErrNotFound
		}
		if err != nil {
			return err
		}
		if previous != nil {
			if !schedulestore.SameScope(*previous, current) {
				return schedulestore.ErrJobChanged
			}
			if current.LastStatus == "running" {
				return schedulestore.ErrAlreadyRunning
			}
			var running int64
			if err := tx.Model(&scheduleJobExecutionRow{}).Where("job_id = ? AND status = ?", id, "running").Count(&running).Error; err != nil {
				return err
			}
			if running != 0 {
				return schedulestore.ErrAlreadyRunning
			}
		}
		if err := tx.Table("schedule_job_executions").Where("job_id = ?", id).Delete(nil).Error; err != nil {
			return err
		}
		if err := tx.Where("job_id = ?", id).Delete(&scheduleJobExecutionStatRow{}).Error; err != nil {
			return err
		}
		return tx.Table("schedule_jobs").Where("id = ?", id).Delete(nil).Error
	})
}

// scheduleWorkProject identifies the project before taking the job row lock.
// Writers check the scope again after locking both rows in project/job order.
func (r *CatalogRepo) scheduleWorkProject(id string) (string, error) {
	var row scheduleJobRow
	if err := r.DB.Select("payload").Where("id = ?", id).Take(&row).Error; err != nil {
		return "", err
	}
	var job domain.ScheduleJob
	if err := json.Unmarshal(row.Payload, &job); err != nil {
		return "", err
	}
	return job.ProjectID, nil
}

func (r *CatalogRepo) projectArchiveScheduledWork(tx *gorm.DB, projectID string) ([]string, int64, error) {
	var enabled []string
	if err := tx.Model(&scheduleJobRow{}).
		Where("enabled = 1").Where(r.sqlPayloadJSONText("projectId")+" = ?", projectID).
		Order("name, id").Pluck("name", &enabled).Error; err != nil {
		return nil, 0, err
	}
	var running int64
	err := tx.Model(&scheduleJobExecutionRow{}).Where("project_id = ? AND status = ?", projectID, "running").Count(&running).Error
	return enabled, running, err
}
