package repo

import (
	"encoding/json"
	"errors"
	"reflect"

	"agentflow/internal/domain"
	"agentflow/internal/schedulestore"
	"gorm.io/gorm"
)

var ErrProjectTriggerConfigExists = schedulestore.ErrTriggerConfigExists

// PutProjectTriggerConfig serializes config writes on the existing project row.
// Locking the parent also protects the first insert across API instances.
func (r *CatalogRepo) PutProjectTriggerConfig(v domain.ScheduleJob) error {
	return r.DB.Transaction(func(tx *gorm.DB) error {
		if err := r.lockScheduleProject(tx, v); err != nil {
			return err
		}
		writer := *r
		writer.deps = &deps{DB: tx}
		return writer.PutScheduleJob(v)
	})
}

// lockScheduleProject also checks the singleton under the project-row lock.
func (r *CatalogRepo) lockScheduleProject(tx *gorm.DB, v domain.ScheduleJob) error {
	if err := r.projects.lockProjectInTx(tx, v.ProjectID); errors.Is(err, gorm.ErrRecordNotFound) {
		// An existing job can outlive its project record. Preserve in-place
		// edits (and its stored owner), but never create or move a config into
		// a missing project. With no new inserts allowed, its own row is a
		// sufficient lock for the compatibility update.
		var row scheduleJobRow
		if err := r.locking(tx).Where("id = ?", v.ID).First(&row).Error; err != nil {
			return err
		}
		var prior domain.ScheduleJob
		if err := json.Unmarshal(row.Payload, &prior); err != nil {
			return err
		}
		if prior.ProjectID != v.ProjectID || prior.SkipDispatch {
			return gorm.ErrRecordNotFound
		}
	} else if err != nil {
		return err
	}
	var rows []scheduleJobRow
	if err := tx.Where(r.sqlJSONText()+" = ?", "$.projectId", v.ProjectID).Find(&rows).Error; err != nil {
		return err
	}
	for _, row := range rows {
		var existing domain.ScheduleJob
		if err := json.Unmarshal(row.Payload, &existing); err != nil {
			return err
		}
		if !existing.SkipDispatch && existing.ID != v.ID {
			return ErrProjectTriggerConfigExists
		}
	}
	return nil
}

func (r *CatalogRepo) SaveScheduleJobDefinition(job, previous domain.ScheduleJob) (domain.ScheduleJob, error) {
	err := r.DB.Transaction(func(tx *gorm.DB) error {
		if job.Enabled {
			if err := r.lockProjectForWork(tx, job.ProjectID); err != nil {
				return err
			}
		}
		if !job.SkipDispatch {
			if err := r.lockScheduleProject(tx, job); err != nil {
				return err
			}
		}
		row, current, err := r.lockScheduleJob(tx, job.ID)
		if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
			return err
		}
		if !schedulestore.SameScope(previous, current) || !reflect.DeepEqual(previous.Notifications, current.Notifications) {
			return schedulestore.ErrJobChanged
		}

		job.LastRunAt, job.LastTraceID, job.LastStatus = current.LastRunAt, current.LastTraceID, current.LastStatus
		job.LastError, job.LastPulled, job.LastDispatched = current.LastError, current.LastPulled, current.LastDispatched
		job.LastAssistantMessage, job.NotificationResult = current.LastAssistantMessage, current.NotificationResult
		job.LastSessionID, job.LastSessionGone = current.LastSessionID, false
		job.FixedSessionID = ""
		if job.UsesFixedSession() && current.UsesFixedSession() && current.ProjectID == job.ProjectID {
			job.FixedSessionID = current.FixedSessionID
		}
		if job.Blockers == nil {
			job.Blockers = current.Blockers
		}
		err = r.writeScheduleJob(tx, row, current, &job)
		if errors.Is(err, gorm.ErrDuplicatedKey) {
			return schedulestore.ErrJobChanged
		}
		return err
	})
	return job, err
}
