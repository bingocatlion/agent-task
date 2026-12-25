package repo

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/insightstore"

	"gorm.io/gorm"
)

var ErrInsightConflict = insightstore.ErrConflict
var _ insightstore.Store = (*InsightsRepo)(nil)

type InsightsRepo struct{ *deps }

type insightSourceRow struct {
	ID        string `gorm:"primaryKey;size:64"`
	ProjectID string `gorm:"size:128;index"`
	TokenHash string `gorm:"size:64;uniqueIndex"`
	Payload   []byte `gorm:"type:json"`
	ExpiresAt time.Time
	RevokedAt *time.Time
}

func (insightSourceRow) TableName() string { return "insight_sources" }

type insightExecutionRow struct {
	// Hashes give case-sensitive, bounded unique keys on MySQL's default collation.
	ID           string    `gorm:"primaryKey;size:64"`
	ExecutionKey string    `gorm:"size:64;uniqueIndex"`
	SourceID     string    `gorm:"size:64;index"`
	ProjectID    string    `gorm:"size:128;index:idx_insight_project_finished,priority:1"`
	UserID       int64     `gorm:"index"`
	Payload      []byte    `gorm:"type:json"`
	ContentHash  string    `gorm:"size:64"`
	FinishedAt   time.Time `gorm:"index:idx_insight_project_finished,priority:2"`
	ReceivedAt   time.Time
}

func (insightExecutionRow) TableName() string { return "insight_executions" }

func (r *InsightsRepo) CreateInsightSource(source domain.InsightSource, tokenHash string) error {
	return r.DB.Create(&insightSourceRow{ID: source.ID, ProjectID: source.ProjectID, TokenHash: tokenHash, Payload: jsonBytes(source), ExpiresAt: source.ExpiresAt}).Error
}
func (r *InsightsRepo) InsightSource(id string) (domain.InsightSource, error) {
	var row insightSourceRow
	if err := r.DB.First(&row, "id = ?", id).Error; err != nil {
		return domain.InsightSource{}, insightSourceError(err)
	}
	return decodeInsightSource(row)
}
func insightSourceError(err error) error {
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return errors.Join(insightstore.ErrNotFound, err)
	}
	return err
}
func decodeInsightSource(row insightSourceRow) (domain.InsightSource, error) {
	var source domain.InsightSource
	err := json.Unmarshal(row.Payload, &source)
	source.RevokedAt = row.RevokedAt
	return source, err
}
func (r *InsightsRepo) InsightSources(projectID string) ([]domain.InsightSource, error) {
	var rows []insightSourceRow
	if err := r.DB.Where("project_id = ?", projectID).Order("id").Find(&rows).Error; err != nil {
		return nil, err
	}
	out := []domain.InsightSource{}
	for _, row := range rows {
		s, err := decodeInsightSource(row)
		if err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, nil
}
func (r *InsightsRepo) ActiveInsightSource(tokenHash string, now time.Time) (domain.InsightSource, error) {
	var row insightSourceRow
	if err := r.DB.Where("token_hash = ? AND revoked_at IS NULL AND expires_at > ?", tokenHash, now).First(&row).Error; err != nil {
		return domain.InsightSource{}, insightSourceError(err)
	}
	return decodeInsightSource(row)
}
func (r *InsightsRepo) RevokeInsightSource(id string, now time.Time) error {
	return r.DB.Model(&insightSourceRow{}).Where("id = ? AND revoked_at IS NULL", id).Update("revoked_at", now).Error
}

// IngestInsightExecution atomically commits an immutable completed execution.
// Both record and execution IDs are unique within a source; retries cannot double count.
func (r *InsightsRepo) IngestInsightExecution(source domain.InsightSource, execution domain.InsightExecution) (bool, error) {
	return r.ingestInsightExecution(context.Background(), source.ID, nil, execution)
}

func (r *InsightsRepo) CommitInsightExecution(ctx context.Context, sourceID, tokenHash string, execution domain.InsightExecution) (bool, error) {
	return r.ingestInsightExecution(ctx, sourceID, &tokenHash, execution)
}
func (r *InsightsRepo) ingestInsightExecution(ctx context.Context, sourceID string, tokenHash *string, execution domain.InsightExecution) (bool, error) {
	payload, err := json.Marshal(execution)
	if err != nil {
		return false, err
	}

	// Serialize against revocation across instances. SQLite test DB has one connection.
	duplicate := false
	err = r.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var credential insightSourceRow
		if err := r.locking(tx).First(&credential, "id = ? AND token_hash IS NOT NULL AND revoked_at IS NULL AND expires_at > ?", sourceID, time.Now().UTC()).Error; err != nil {
			return insightSourceError(err)
		}
		if tokenHash != nil && credential.TokenHash != *tokenHash {
			return insightstore.ErrNotFound
		}
		source, err := decodeInsightSource(credential)
		if err != nil {
			return err
		}
		if source.ID != sourceID || source.ProjectID != credential.ProjectID || !time.Now().Before(source.ExpiresAt) ||
			execution.ExternalUserID != "" && source.UserMappings[execution.ExternalUserID] <= 0 {
			return insightstore.ErrNotFound
		}
		row := insightExecutionRow{ID: hexSHA256(source.ID + "\x00" + execution.ID), ExecutionKey: hexSHA256(source.ID + "\x00" + execution.ExternalExecutionID), SourceID: source.ID, ProjectID: source.ProjectID, UserID: source.UserMappings[execution.ExternalUserID], Payload: payload, ContentHash: hexSHA256(string(payload)), FinishedAt: execution.FinishedAt, ReceivedAt: time.Now().UTC()}
		var existing insightExecutionRow
		err = tx.Where("id = ? OR execution_key = ?", row.ID, row.ExecutionKey).First(&existing).Error
		switch {
		case err == nil:
			if !matchesInsightReplay(existing, row, execution) {
				return ErrInsightConflict
			}
			duplicate = true
		case errors.Is(err, gorm.ErrRecordNotFound):
			if err := tx.Create(&row).Error; err != nil {
				return err
			}
		default:
			return err
		}
		if !time.Now().Before(source.ExpiresAt) {
			return insightstore.ErrNotFound
		}
		return nil
	})
	return err == nil && duplicate, err
}

func matchesInsightReplay(existing, incoming insightExecutionRow, execution domain.InsightExecution) bool {
	if existing.ID != incoming.ID || existing.ExecutionKey != incoming.ExecutionKey || existing.SourceID != incoming.SourceID ||
		existing.ProjectID != incoming.ProjectID || existing.UserID != incoming.UserID || existing.ContentHash != incoming.ContentHash ||
		existing.ReceivedAt.IsZero() {
		return false
	}
	var stored domain.InsightExecution
	if json.Unmarshal(existing.Payload, &stored) != nil {
		return false
	}
	// MySQL JSON and PostgreSQL JSONB may change the stored JSON's encoding.
	// Compare its typed value while the hash still binds the original request.
	stored.StartedAt, stored.FinishedAt = stored.StartedAt.UTC(), stored.FinishedAt.UTC()
	execution.StartedAt, execution.FinishedAt = execution.StartedAt.UTC(), execution.FinishedAt.UTC()
	return reflect.DeepEqual(stored, execution)
}

func (r *InsightsRepo) InsightExecutions(ctx context.Context, filter domain.AnalyticsFilter) ([]insightstore.Execution, error) {
	rows := []insightExecutionRow{}
	q := r.DB.WithContext(ctx).Model(&insightExecutionRow{})
	if filter.ProjectID != "" {
		q = q.Where("project_id = ?", filter.ProjectID)
	}
	if filter.ProjectIDs != nil {
		if len(filter.ProjectIDs) == 0 {
			return []insightstore.Execution{}, nil
		}
		q = q.Where("project_id IN ?", filter.ProjectIDs)
	}
	if filter.UserID != "" {
		q = q.Where("user_id = ?", filter.UserID)
	}
	if !filter.From.IsZero() {
		q = q.Where("finished_at >= ?", filter.From)
	}
	if !filter.To.IsZero() {
		q = q.Where("finished_at <= ?", filter.To)
	}
	err := q.Order("finished_at, id").Find(&rows).Error
	if err != nil {
		return nil, err
	}
	out := make([]insightstore.Execution, 0, len(rows))
	for _, row := range rows {
		item := insightstore.Execution{ID: row.ID, SourceID: row.SourceID, ProjectID: row.ProjectID, UserID: row.UserID}
		if err := json.Unmarshal(row.Payload, &item.Value); err != nil {
			return nil, err
		}
		out = append(out, item)
	}
	return out, nil
}
