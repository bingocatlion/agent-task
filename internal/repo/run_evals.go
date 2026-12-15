package repo

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/runstore"
	"gorm.io/gorm"
)

const maxRunEvalsPerRun = 10

var _ runstore.EvaluationHTTP = (*RunsRepo)(nil)

func (r *RunsRepo) PutRunEval(v domain.RunEvalRecord) error {
	return r.putRunEval(r.DB, v)
}

// StartRunEval stores v unless the run already has a recent running evaluation.
// Locking the run row makes the check and the insert one step
// across API replicas. A running row that is no longer live is failed with the
// interrupted message. It reports whether v was stored.
func (r *RunsRepo) StartRunEval(v domain.RunEvalRecord, staleBefore time.Time, interrupted string) (bool, error) {
	if v.ID == "" || v.RunID == "" || v.Status != domain.RunEvalRunning {
		return false, fmt.Errorf("a running eval, id and runId are required")
	}
	if v.CreatedAt.IsZero() {
		v.CreatedAt = time.Now().UTC()
	}
	started := false
	err := r.DB.Transaction(func(tx *gorm.DB) error {
		run, err := r.takeRunForUpdate(tx, v.RunID)
		if err != nil {
			return err
		}
		if !domain.TerminalRunStatus(run.Status) {
			return apperr.New(apperr.Conflict, "请等 LOOP 跑完后再评测")
		}
		active, busy, err := findActiveRunEval(tx, v.RunID)
		if err != nil {
			return err
		}
		if busy {
			if active.CreatedAt.After(staleBefore) {
				return nil
			}
			active.Status = domain.RunEvalFailed
			active.Error = interrupted
			active.FinishedAt = time.Now().UTC()
			if err := r.putRunEval(tx, active); err != nil {
				return err
			}
		}
		values, err := runEvalValues(v)
		if err != nil {
			return err
		}
		if err := tx.Table("run_evals").Create(values).Error; err != nil {
			return err
		}
		if err := r.trimRunEvals(tx, v.RunID); err != nil {
			return err
		}
		started = true
		return nil
	})
	return started && err == nil, err
}

func (r *RunsRepo) putRunEval(db *gorm.DB, v domain.RunEvalRecord) error {
	if v.ID == "" || v.RunID == "" {
		return fmt.Errorf("run eval id and runId are required")
	}
	if v.CreatedAt.IsZero() {
		v.CreatedAt = time.Now().UTC()
	}
	values, err := runEvalValues(v)
	if err != nil {
		return err
	}
	if err := upsert(db, "run_evals", values); err != nil {
		return err
	}
	return r.trimRunEvals(db, v.RunID)
}

func runEvalValues(v domain.RunEvalRecord) (map[string]any, error) {
	payload, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"id": v.ID, "run_id": v.RunID, "status": v.Status, "score": v.Score, "passed": v.Passed,
		"model": v.Model, "created_by": v.CreatedBy, "payload": payload,
		"created_at": timePtr(v.CreatedAt), "finished_at": timePtr(v.FinishedAt),
	}, nil
}

func (r *RunsRepo) SaveRunEvalFacts(runID, id string, facts domain.RunEvalFacts) (bool, error) {
	_, applied, err := r.changeRunEval(runID, id, func(record *domain.RunEvalRecord) bool {
		if record.Status != domain.RunEvalRunning {
			return false
		}
		record.Facts = facts
		return true
	})
	return applied, err
}

func (r *RunsRepo) FinishRunEval(runID, id string, result *domain.RunEvalResult, failure string) (domain.RunEvalRecord, bool, error) {
	return r.changeRunEval(runID, id, func(record *domain.RunEvalRecord) bool {
		if record.Status != domain.RunEvalRunning {
			return false
		}
		record.FinishedAt = time.Now().UTC()
		if result == nil {
			record.Status = domain.RunEvalFailed
			record.Error = failure
		} else {
			record.Status = domain.RunEvalSucceeded
			record.Score, record.Passed, record.Result = result.Score, result.Passed, *result
		}
		return true
	})
}

func (r *RunsRepo) SaveRunEvalRecommendationResults(runID, id string, recommendations []domain.RunEvalRecommendation) (domain.RunEvalRecord, error) {
	results := make(map[string]domain.RunEvalRecommendation, len(recommendations))
	for _, result := range recommendations {
		results[result.ID] = result
	}
	record, _, err := r.changeRunEval(runID, id, func(record *domain.RunEvalRecord) bool {
		if record.Status != domain.RunEvalSucceeded {
			return false
		}
		changed := false
		for i, item := range record.Result.Recommendations {
			if result, ok := results[item.ID]; ok && item.Status != domain.RunEvalRecApplied {
				record.Result.Recommendations[i] = result
				changed = true
			}
		}
		return changed
	})
	return record, err
}

// Lock the parent in the same order as start and deletion. Changes may only
// update an existing evaluation, even if the worker returns after deletion.
func (r *RunsRepo) changeRunEval(runID, id string, change func(*domain.RunEvalRecord) bool) (domain.RunEvalRecord, bool, error) {
	var record domain.RunEvalRecord
	applied := false
	err := r.DB.Transaction(func(tx *gorm.DB) error {
		if _, err := r.takeRunForUpdate(tx, runID); err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return nil
			}
			return err
		}
		var row runEvalRow
		if err := tx.Where("run_id = ? AND id = ?", runID, id).Take(&row).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return nil
			}
			return err
		}
		record, _ = runEvalFromRow(row)
		if !change(&record) {
			return nil
		}
		values, err := runEvalValues(record)
		if err != nil {
			return err
		}
		applied = true
		return tx.Model(&runEvalRow{}).Where("run_id = ? AND id = ?", runID, id).Updates(values).Error
	})
	if err != nil {
		return domain.RunEvalRecord{}, false, err
	}
	return record, applied, nil
}

func (r *RunsRepo) RunEval(id string) (domain.RunEvalRecord, bool) {
	rec, found, _ := readRunEval(r.DB.Where("id = ?", id))
	return rec, found
}

func (r *RunsRepo) ReadRunEvalForRun(runID, id string) (domain.RunEvalRecord, bool, error) {
	return readRunEval(r.DB.Where("run_id = ? AND id = ?", runID, id))
}

func (r *RunsRepo) LatestRunEval(runID string) (domain.RunEvalRecord, bool) {
	rec, found, _ := r.ReadLatestRunEval(runID)
	return rec, found
}

func (r *RunsRepo) ReadLatestRunEval(runID string) (domain.RunEvalRecord, bool, error) {
	return readRunEval(r.DB.Where("run_id = ? AND id NOT LIKE ?", runID, sopDetectionIDPrefix+"%").Order("created_at DESC, id DESC").Limit(1))
}

func readRunEval(query *gorm.DB) (domain.RunEvalRecord, bool, error) {
	var row runEvalRow
	err := query.Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return domain.RunEvalRecord{}, false, nil
	}
	if err != nil {
		return domain.RunEvalRecord{}, false, err
	}
	rec, found := runEvalFromRow(row)
	return rec, found, nil
}

func (r *RunsRepo) ListRunEvals(runID string) []domain.RunEvalRecord {
	items, _ := r.ReadRunEvals(runID)
	return items
}

func (r *RunsRepo) ReadRunEvals(runID string) ([]domain.RunEvalRecord, error) {
	var rows []runEvalRow
	if err := r.DB.Where("run_id = ?", runID).Order("created_at DESC, id DESC").Limit(maxRunEvalsPerRun).Find(&rows).Error; err != nil {
		return nil, err
	}
	out := make([]domain.RunEvalRecord, 0, len(rows))
	for _, row := range rows {
		rec, _ := runEvalFromRow(row)
		out = append(out, rec)
	}
	return out, nil
}

func (r *RunsRepo) ActiveRunEval(runID string) (domain.RunEvalRecord, bool) {
	record, exists, _ := findActiveRunEval(r.DB, runID)
	return record, exists
}

func findActiveRunEval(db *gorm.DB, runID string) (domain.RunEvalRecord, bool, error) {
	var row runEvalRow
	if err := db.Where("run_id = ? AND status = ? AND id NOT LIKE ?", runID, domain.RunEvalRunning, sopDetectionIDPrefix+"%").Order("created_at DESC").Limit(1).Take(&row).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return domain.RunEvalRecord{}, false, nil
		}
		return domain.RunEvalRecord{}, false, err
	}
	record, exists := runEvalFromRow(row)
	return record, exists, nil
}

func (r *RunsRepo) trimRunEvals(db *gorm.DB, runID string) error {
	var ids []string
	// MySQL rejects a bare OFFSET. Pair it with an explicit LIMIT, the same way
	// definition revisions are trimmed.
	var err error
	if r.isMySQL() {
		err = db.Raw(
			"SELECT id FROM run_evals WHERE run_id = ? AND id NOT LIKE 'sop-check-%' ORDER BY created_at DESC, id DESC LIMIT 18446744073709551615 OFFSET ?",
			runID, maxRunEvalsPerRun).Scan(&ids).Error
	} else {
		err = db.Model(&runEvalRow{}).Where("run_id = ? AND id NOT LIKE ?", runID, "sop-check-%").Order("created_at DESC, id DESC").Limit(math.MaxInt64).Offset(maxRunEvalsPerRun).Pluck("id", &ids).Error
	}
	if err != nil {
		return err
	}
	if len(ids) == 0 {
		return nil
	}
	return db.Where("id IN ?", ids).Delete(&runEvalRow{}).Error
}

func runEvalFromRow(row runEvalRow) (domain.RunEvalRecord, bool) {
	var rec domain.RunEvalRecord
	if json.Unmarshal(row.Payload, &rec) != nil {
		rec = domain.RunEvalRecord{ID: row.ID, RunID: row.RunID}
	}
	rec.ID = row.ID
	rec.RunID = row.RunID
	rec.Status = row.Status
	rec.Score = row.Score
	rec.Passed = row.Passed
	rec.Model = row.Model
	rec.CreatedBy = row.CreatedBy
	if row.Created != nil {
		rec.CreatedAt = *row.Created
	}
	if row.Finished != nil {
		rec.FinishedAt = *row.Finished
	}
	return rec, true
}
