package repo

import (
	"encoding/json"
	"errors"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

var _ runstore.SOPDetections = (*RunsRepo)(nil)

const sopDetectionIDPrefix = domain.SOPDetectionEvalIDPrefix

func SOPDetectionEvalID(runID string) string {
	return domain.SOPDetectionEvalID(runID)
}

func (r *RunsRepo) ReadSOPDetectionRun(id string) (domain.Run, error) {
	run, err := r.RunWithNodes(id)
	if err != nil || run.ID == "" {
		return run, err
	}
	err = r.loadRunEvents(&run)
	return run, err
}

func (r *RunsRepo) PendingSOPDetections(projectID string, since, staleBefore time.Time, limit int) ([]string, error) {
	return r.pendingSOPDetections(projectID, nil, nil, since, staleBefore, limit)
}

func (r *RunsRepo) PendingSOPDetectionsForWorkflows(projectID string, workflowIDs []string, since, staleBefore time.Time, limit int) ([]string, error) {
	if len(workflowIDs) == 0 {
		return nil, nil
	}
	return r.pendingSOPDetections(projectID, workflowIDs, nil, since, staleBefore, limit)
}

func (r *RunsRepo) PendingSOPDetectionsExcludingWorkflows(projectID string, excludeWorkflowIDs []string, since, staleBefore time.Time, limit int) ([]string, error) {
	return r.pendingSOPDetections(projectID, nil, excludeWorkflowIDs, since, staleBefore, limit)
}

func (r *RunsRepo) sopDetectionRuns(db *gorm.DB, projectID string) *gorm.DB {
	project := r.sqlExecutionContextJSONText("projectId")
	issue := r.sqlExecutionContextJSONText("issueId")
	purpose := r.sqlExecutionContextJSONText("purpose")
	snapshotMode := r.sqlColumnJSONText("snapshot", "collaborationMode")
	issueProject := r.sqlColumnJSONText("issues.payload", "projectId")
	return db.Table("runs").
		Where("runs.status IN ?", []string{"succeeded", "failed"}).
		Where("runs.workflow_id <> '' AND COALESCE(runs.kind, '') <> ?", domain.RunKindWorkspace).
		Where("COALESCE("+snapshotMode+", '') <> ?", "group").
		Where("COALESCE("+purpose+", '') <> ?", domain.RunPurposeEvolutionReplay).
		Where("(TRIM("+project+") = ? OR (COALESCE(NULLIF(TRIM("+project+"), 'null'), '') = '' AND EXISTS (SELECT 1 FROM issues WHERE issues.id = "+issue+" AND COALESCE(NULLIF(issues.project_id, ''), "+issueProject+") = ?)))", projectID, projectID)
}

func (r *RunsRepo) pendingSOPDetections(projectID string, includeWorkflowIDs, excludeWorkflowIDs []string, since, staleBefore time.Time, limit int) ([]string, error) {
	if projectID == "" || limit <= 0 {
		return nil, nil
	}
	var ids []string
	q := r.sopDetectionRuns(r.DB, projectID).
		Joins("LEFT JOIN run_evals AS checks ON checks.run_id = runs.id AND checks.id LIKE ?", sopDetectionIDPrefix+"%").
		Where("runs.created_at >= ?", since).
		Where("(checks.id IS NULL OR (checks.status = ? AND checks.created_at < ?))", domain.RunEvalRunning, staleBefore)
	if len(includeWorkflowIDs) > 0 {
		q = q.Where("runs.workflow_id IN ?", includeWorkflowIDs)
	}
	if len(excludeWorkflowIDs) > 0 {
		q = q.Where("runs.workflow_id NOT IN ?", excludeWorkflowIDs)
	}
	err := q.Order("runs.created_at, runs.id").Limit(limit).Pluck("runs.id", &ids).Error
	return ids, err
}

func (r *RunsRepo) ClaimSOPDetection(projectID string, rec domain.RunEvalRecord, staleBefore time.Time) (bool, error) {
	if projectID == "" || rec.RunID == "" || rec.ID != domain.SOPDetectionEvalID(rec.RunID) || rec.Status != domain.RunEvalRunning || !rec.SOPDetection {
		return false, errors.New("invalid SOP detection claim")
	}
	row := runEvalRow{ID: rec.ID, RunID: rec.RunID, Status: rec.Status, Model: rec.Model, CreatedBy: rec.CreatedBy, Payload: mustJSON(rec), Created: timePtr(rec.CreatedAt)}
	claimed := false
	err := r.DB.Transaction(func(tx *gorm.DB) error {
		var run runRow
		err := r.locking(r.sopDetectionRuns(tx, projectID)).Select("runs.id").Where("runs.id = ?", rec.RunID).Take(&run).Error
		if errors.Is(err, gorm.ErrRecordNotFound) || err == nil && run.ID != rec.RunID {
			return nil
		}
		if err != nil {
			return err
		}
		result := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&row)
		if result.Error == nil && result.RowsAffected == 0 {
			result = tx.Model(&runEvalRow{}).Where("id = ? AND run_id = ? AND status = ? AND created_at < ?", rec.ID, rec.RunID, domain.RunEvalRunning, staleBefore).
				Updates(map[string]any{"model": rec.Model, "created_by": rec.CreatedBy, "created_at": row.Created, "payload": row.Payload})
		}
		claimed = result.RowsAffected > 0
		return result.Error
	}, r.admissionTxOptions()...)
	return claimed && err == nil, err
}

func (r *RunsRepo) sopDetectionClaim(projectID string, rec domain.RunEvalRecord) *gorm.DB {
	run := r.sopDetectionRuns(r.DB, projectID).Select("1").Where("runs.id = run_evals.run_id")
	return r.DB.Model(&runEvalRow{}).
		Where("id = ? AND run_id = ? AND status = ? AND created_at = ?", domain.SOPDetectionEvalID(rec.RunID), rec.RunID, domain.RunEvalRunning, rec.CreatedAt).
		Where("EXISTS (?)", run)
}

func (r *RunsRepo) OwnsSOPDetection(projectID string, rec domain.RunEvalRecord) (bool, error) {
	var count int64
	err := r.sopDetectionClaim(projectID, rec).Count(&count).Error
	return count != 0, err
}

func (r *RunsRepo) FinishSOPDetection(projectID string, rec domain.RunEvalRecord) error {
	if projectID == "" || rec.RunID == "" || rec.ID != domain.SOPDetectionEvalID(rec.RunID) || !rec.SOPDetection ||
		(rec.Status != domain.RunEvalSucceeded && rec.Status != domain.RunEvalFailed) {
		return errors.New("invalid SOP detection outcome")
	}
	return r.sopDetectionClaim(projectID, rec).
		Updates(map[string]any{"status": rec.Status, "score": rec.Score, "passed": rec.Passed, "payload": mustJSON(rec), "finished_at": timePtr(rec.FinishedAt)}).Error
}

func (r *RunsRepo) SOPDetectionEvaluations(runIDs []string) map[string]domain.RunEvalRecord {
	out, _ := r.ReadSOPDetectionEvaluations(runIDs)
	return out
}

func (r *RunsRepo) ReadSOPDetectionEvaluations(runIDs []string) (map[string]domain.RunEvalRecord, error) {
	out := make(map[string]domain.RunEvalRecord, len(runIDs))
	if len(runIDs) == 0 {
		return out, nil
	}
	var rows []runEvalRow
	if err := r.DB.Where("run_id IN ? AND id LIKE ? AND status = ?", runIDs, sopDetectionIDPrefix+"%", domain.RunEvalSucceeded).Find(&rows).Error; err != nil {
		return nil, err
	}
	for _, row := range rows {
		if rec, ok := runEvalFromRow(row); ok {
			out[rec.RunID] = rec
		}
	}
	return out, nil
}

func (r *RunsRepo) SOPDetectionTools(runID string, limit int) ([]domain.TelemetryEvent, error) {
	return r.sopDetectionTools(r.DB, runID, limit)
}

func (r *RunsRepo) ReadSOPDetectionTools(projectID, runID string, limit int) ([]domain.TelemetryEvent, error) {
	scope := r.sopDetectionRuns(r.DB, projectID).Select("1").Where("runs.id = run_telemetry.run_id")
	return r.sopDetectionTools(r.DB.Where("EXISTS (?)", scope), runID, limit)
}

func (r *RunsRepo) sopDetectionTools(db *gorm.DB, runID string, limit int) ([]domain.TelemetryEvent, error) {
	var payloads [][]byte
	err := db.Table("run_telemetry").Where("run_id = ? AND "+r.sqlPayloadJSONText("category")+" = ?", runID, "tool").
		Order("seq DESC").Limit(limit).Pluck("payload", &payloads).Error
	if err != nil {
		return nil, err
	}
	events := make([]domain.TelemetryEvent, 0, len(payloads))
	for _, raw := range payloads {
		var ev domain.TelemetryEvent
		if json.Unmarshal(raw, &ev) == nil {
			events = append(events, ev)
		}
	}
	return events, nil
}

// EvolutionReplayTokensSince returns the total token usage consumed by
// evolution replay runs for a project since the given UTC timestamp.
func (r *RunsRepo) EvolutionReplayTokensSince(projectID string, since time.Time) (int64, error) {
	project := r.sqlExecutionContextJSONText("projectId")
	purpose := r.sqlExecutionContextJSONText("purpose")
	var rows []runRow
	if err := r.DB.Select("id", "usage_json").
		Where("created_at >= ?", since).
		Where(purpose+" = ?", domain.RunPurposeEvolutionReplay).
		Where(project+" = ?", projectID).
		Find(&rows).Error; err != nil {
		return 0, err
	}
	var total int64
	runIDs := make([]string, 0, len(rows))
	missingUsage := map[string]bool{}
	for _, row := range rows {
		var u domain.TokenUsage
		if len(row.UsageJSON) > 0 {
			_ = json.Unmarshal(row.UsageJSON, &u)
		}
		t := u.TotalTokens
		if t <= 0 {
			t = u.InputTokens + u.OutputTokens + u.CacheReadTokens + u.CacheWriteTokens + u.ReasoningTokens
		}
		if t > 0 {
			total += t
		} else {
			runIDs = append(runIDs, row.ID)
			missingUsage[row.ID] = true
		}
	}
	if len(runIDs) > 0 {
		var nodeRows []runNodeRow
		if err := r.DB.Select("run_id", "payload").Where("run_id IN ?", runIDs).Find(&nodeRows).Error; err != nil {
			return 0, err
		}
		for _, nr := range nodeRows {
			if !missingUsage[nr.RunID] {
				continue
			}
			var node domain.NodeRun
			if json.Unmarshal(nr.Payload, &node) == nil {
				t := node.Usage.TotalTokens
				if t <= 0 {
					t = node.Usage.InputTokens + node.Usage.OutputTokens + node.Usage.CacheReadTokens + node.Usage.CacheWriteTokens + node.Usage.ReasoningTokens
				}
				if t > 0 {
					total += t
				}
			}
		}
	}
	return total, nil
}
