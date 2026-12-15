package repo

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/previewstore"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

type PreviewsRepo struct {
	*deps
}

var _ previewstore.Store = (*PreviewsRepo)(nil)

func previewFromRow(row runPreviewRow) domain.RunPreview {
	p := domain.RunPreview{
		ID: row.ID, RunID: row.RunID, ProjectID: row.ProjectID, Kind: row.Kind, Status: row.Status,
		SourcePath: row.SourcePath, StorageKey: row.StorageKey, ContentSHA256: row.ContentSHA256,
		CompressedSize: row.CompressedSize, ExpandedSize: row.ExpandedSize, FileCount: row.FileCount,
		EntryFile: row.EntryFile, SPAFallback: row.SPAFallback, BackendURL: row.BackendURL, OwnerRunnerID: row.OwnerRunnerID,
		ScreenshotKey: row.ScreenshotKey, ErrorText: row.ErrorText, UploadTokenHash: row.UploadTokenHash,
		UploadMaxBytes: row.UploadMaxBytes,
	}
	if row.UploadExpiresAt != nil {
		p.UploadExpiresAt = *row.UploadExpiresAt
	}
	if row.ArchiveLeaseUntil != nil {
		p.ArchiveLeaseUntil = *row.ArchiveLeaseUntil
	}
	if row.LastAccessedAt != nil {
		p.LastAccessedAt = *row.LastAccessedAt
	}
	if row.ExpiresAt != nil {
		p.ExpiresAt = *row.ExpiresAt
	}
	if row.Created != nil {
		p.CreatedAt = *row.Created
	}
	if row.Updated != nil {
		p.UpdatedAt = *row.Updated
	}
	return p
}

func previewRowValues(p domain.RunPreview) map[string]any {
	return map[string]any{
		"id": p.ID, "run_id": p.RunID, "project_id": p.ProjectID, "kind": p.Kind, "status": p.Status,
		"source_path": p.SourcePath, "storage_key": p.StorageKey, "content_sha256": p.ContentSHA256,
		"compressed_size": p.CompressedSize, "expanded_size": p.ExpandedSize, "file_count": p.FileCount,
		"entry_file": p.EntryFile, "spa_fallback": p.SPAFallback, "backend_url": p.BackendURL, "owner_runner_id": p.OwnerRunnerID,
		"screenshot_key": p.ScreenshotKey, "error_text": p.ErrorText, "upload_token_hash": p.UploadTokenHash,
		"upload_max_bytes": p.UploadMaxBytes, "upload_expires_at": timePtr(p.UploadExpiresAt),
		"archive_lease_until": timePtr(p.ArchiveLeaseUntil),
		"last_accessed_at":    timePtr(p.LastAccessedAt), "expires_at": timePtr(p.ExpiresAt),
		"created_at": timePtr(p.CreatedAt), "updated_at": timePtr(p.UpdatedAt),
	}
}

func (r *PreviewsRepo) PutPreview(p domain.RunPreview) error {
	if strings.TrimSpace(p.ID) == "" {
		p.ID = NewPreviewID(p.RunID)
	}
	now := time.Now().UTC()
	if p.CreatedAt.IsZero() {
		p.CreatedAt = now
	}
	p.UpdatedAt = now
	return upsert(r.DB, "run_previews", previewRowValues(p))
}

// ClaimPreviewArchive atomically takes the local/reconcile archive lease.
// Only one caller can hold a live lease; expired archiving rows may be reclaimed.
func (r *PreviewsRepo) ClaimPreviewArchive(id string, now, until time.Time) (domain.RunPreview, bool, error) {
	id = strings.TrimSpace(id)
	if id == "" || !until.After(now) {
		return domain.RunPreview{}, false, nil
	}
	now = now.UTC()
	until = until.UTC()
	var row runPreviewRow
	err := r.DB.Transaction(func(tx *gorm.DB) error {
		result := tx.Model(&runPreviewRow{}).Where("id = ? AND COALESCE(upload_token_hash, '') = ''", id).
			Where("(status = ? OR (status = ? AND (archive_lease_until IS NULL OR archive_lease_until <= ?)))",
				domain.PreviewPending, domain.PreviewArchiving, now).
			Updates(map[string]any{
				"status":              domain.PreviewArchiving,
				"error_text":          "",
				"archive_lease_until": timePtr(until),
				"updated_at":          now,
			})
		if result.Error != nil || result.RowsAffected != 1 {
			return result.Error
		}
		return tx.Where("id = ?", id).Take(&row).Error
	})
	return previewFromRow(row), row.ID != "" && err == nil, err
}

// PublishPreviewArchive uses the persisted claim, allowing unrelated metadata
// edits to survive the archive completion.
func (r *PreviewsRepo) PublishPreviewArchive(p domain.RunPreview, now time.Time) (bool, error) {
	return r.publishPreviewArchive(r.DB, p, now)
}

// The ready reference and the content commit together. A rejected publication
// leaves neither a new reference nor an unreferenced upload behind.
func (r *PreviewsRepo) PublishPreviewArchiveWithBlob(ctx context.Context, p domain.RunPreview, content []byte, now time.Time) (bool, error) {
	hash := strings.ToLower(strings.TrimSpace(p.ContentSHA256))
	if _, err := hex.DecodeString(hash); err != nil || len(hash) != 64 ||
		p.StorageKey != hash || p.CompressedSize != int64(len(content)) {
		return false, errors.New("invalid preview archive content metadata")
	}
	var published bool
	err := r.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var err error
		published, err = r.publishPreviewArchive(tx, p, now)
		if err != nil || !published {
			return err
		}
		return putPreviewBlob(tx, hash, content, now.UTC())
	})
	return published && err == nil, err
}

func (r *PreviewsRepo) publishPreviewArchive(db *gorm.DB, p domain.RunPreview, now time.Time) (bool, error) {
	if p.Status != domain.PreviewArchiving && !(p.Status == domain.PreviewPending && p.UploadTokenHash != "") {
		return false, nil
	}
	query := previewArchiveOwner(db, p)
	switch {
	case p.UploadTokenHash != "":
		query = query.Where("(upload_expires_at IS NULL OR upload_expires_at > ?)", now.UTC())
	case !p.ArchiveLeaseUntil.IsZero():
		query = query.Where("archive_lease_until > ?", now.UTC())
	default:
		return false, nil
	}
	result := query.Updates(map[string]any{
		"status": domain.PreviewReady, "updated_at": now.UTC(), "expires_at": timePtr(p.ExpiresAt),
		"storage_key": p.StorageKey, "content_sha256": p.ContentSHA256, "entry_file": p.EntryFile,
		"compressed_size": p.CompressedSize, "expanded_size": p.ExpandedSize, "file_count": p.FileCount,
		"error_text": "", "upload_token_hash": "", "archive_lease_until": nil,
	})
	if result.Error != nil {
		return false, result.Error
	}
	return result.RowsAffected == 1, nil
}

// ClosePreviewArchive records an unsuccessful outcome only for the observed
// pending or archiving attempt.
func (r *PreviewsRepo) ClosePreviewArchive(expected domain.RunPreview, status, message string, now time.Time) (bool, error) {
	if status != domain.PreviewFailed && status != domain.PreviewSkipped {
		return false, fmt.Errorf("invalid preview archive outcome %q", status)
	}
	if expected.Status != domain.PreviewPending && expected.Status != domain.PreviewArchiving {
		return false, nil
	}
	result := previewArchiveOwner(r.DB, expected).Updates(map[string]any{
		"status":              status,
		"error_text":          message,
		"upload_token_hash":   "",
		"archive_lease_until": nil,
		"updated_at":          now.UTC(),
	})
	if result.Error != nil {
		return false, result.Error
	}
	return result.RowsAffected == 1, nil
}

func previewArchiveOwner(db *gorm.DB, expected domain.RunPreview) *gorm.DB {
	query := db.Model(&runPreviewRow{}).
		Where("id = ? AND run_id = ? AND status = ? AND COALESCE(upload_token_hash, '') = ?",
			expected.ID, expected.RunID, expected.Status, expected.UploadTokenHash)
	if expected.ArchiveLeaseUntil.IsZero() {
		return query.Where("archive_lease_until IS NULL")
	}
	return query.Where("archive_lease_until = ?", expected.ArchiveLeaseUntil)
}

func (r *PreviewsRepo) Preview(id string) (domain.RunPreview, bool) {
	var row runPreviewRow
	if err := r.DB.Where("id = ?", id).Take(&row).Error; err != nil {
		return domain.RunPreview{}, false
	}
	return previewFromRow(row), true
}

// RunsAwaitingBuiltPreview returns runs whose static-site build already
// succeeded and whose workspace is still on disk, but which have no preview
// row yet. The run may still be waiting on a later gate.
func (r *PreviewsRepo) RunsAwaitingBuiltPreview() ([]string, error) {
	var ids []string
	err := r.DB.Model(&runRow{}).
		Select("DISTINCT runs.id").
		Joins("JOIN run_nodes ON run_nodes.run_id = runs.id AND run_nodes.node_id = ? AND run_nodes.status = ?", domain.PreviewBuildNodeID, "succeeded").
		Joins("LEFT JOIN run_previews ON run_previews.run_id = runs.id").
		Where("runs.workspace_cleaned_at IS NULL AND runs.status <> ? AND run_previews.id IS NULL", "cancelled").
		Pluck("runs.id", &ids).Error
	return ids, err
}

func (r *PreviewsRepo) PreviewByRun(runID string) (domain.RunPreview, bool) {
	var row runPreviewRow
	if err := r.DB.Where("run_id = ?", runID).Take(&row).Error; err != nil {
		return domain.RunPreview{}, false
	}
	return previewFromRow(row), true
}

func (r *PreviewsRepo) PreviewsByStatus(status string) []domain.RunPreview {
	var rows []runPreviewRow
	if err := r.DB.Where("status = ?", status).Find(&rows).Error; err != nil {
		return nil
	}
	out := make([]domain.RunPreview, 0, len(rows))
	for _, row := range rows {
		out = append(out, previewFromRow(row))
	}
	return out
}

func (r *PreviewsRepo) ExpiredReadyPreviews(now time.Time) []domain.RunPreview {
	var rows []runPreviewRow
	if err := r.DB.Where("status = ? AND expires_at IS NOT NULL AND expires_at <= ?", domain.PreviewReady, now).
		Find(&rows).Error; err != nil {
		return nil
	}
	out := make([]domain.RunPreview, 0, len(rows))
	for _, row := range rows {
		out = append(out, previewFromRow(row))
	}
	return out
}

func (r *PreviewsRepo) ReadyPreviewsByStorageKey(key string) []domain.RunPreview {
	var rows []runPreviewRow
	if err := r.DB.Where("storage_key = ? AND status = ?", key, domain.PreviewReady).Find(&rows).Error; err != nil {
		return nil
	}
	out := make([]domain.RunPreview, 0, len(rows))
	for _, row := range rows {
		out = append(out, previewFromRow(row))
	}
	return out
}

func (r *PreviewsRepo) MarkPreviewAccessed(id string, now time.Time) error {
	return r.DB.Model(&runPreviewRow{}).Where("id = ?", id).Updates(map[string]any{
		"last_accessed_at": now, "updated_at": now,
	}).Error
}

func (r *PreviewsRepo) UpdatePreviewBackendURL(id, backendURL string) error {
	id = strings.TrimSpace(id)
	if id == "" {
		return errors.New("empty preview id")
	}
	backendURL = strings.TrimSpace(backendURL)
	now := time.Now().UTC()
	return r.DB.Transaction(func(tx *gorm.DB) error {
		if err := tx.Model(&runPreviewRow{}).
			Where("id = ?", id).
			Updates(map[string]any{
				"backend_url": backendURL,
				"updated_at":  now,
			}).Error; err != nil {
			return err
		}
		return tx.Model(&previewSessionRow{}).
			Where("preview_id = ? AND revoked_at IS NULL", id).
			Update("backend_url", backendURL).Error
	})
}

func (r *PreviewsRepo) SetRunWorkspaceCleanupHold(runID string, until time.Time) error {
	return r.DB.Model(&runRow{}).Where("id = ?", runID).Update("workspace_cleanup_not_before", timePtr(until)).Error
}

func (r *PreviewsRepo) ClearRunWorkspaceCleanupHold(runID string) error {
	return r.DB.Model(&runRow{}).Where("id = ?", runID).Update("workspace_cleanup_not_before", nil).Error
}

func sessionFromRow(row previewSessionRow) domain.PreviewSession {
	s := domain.PreviewSession{ID: row.ID, PreviewID: row.PreviewID, TokenHash: row.TokenHash, BackendURL: row.BackendURL}
	if row.ExpiresAt != nil {
		s.ExpiresAt = *row.ExpiresAt
	}
	if row.Created != nil {
		s.CreatedAt = *row.Created
	}
	if row.LastAccessedAt != nil {
		s.LastAccessedAt = *row.LastAccessedAt
	}
	if row.RevokedAt != nil {
		s.RevokedAt = *row.RevokedAt
	}
	return s
}

func (r *PreviewsRepo) PutPreviewSession(s domain.PreviewSession) error {
	if strings.TrimSpace(s.ID) == "" {
		raw := make([]byte, 8)
		if _, err := rand.Read(raw); err != nil {
			return err
		}
		s.ID = "ps-" + hex.EncodeToString(raw)
	}
	now := time.Now().UTC()
	if s.CreatedAt.IsZero() {
		s.CreatedAt = now
	}
	return r.DB.Transaction(func(tx *gorm.DB) error {
		var preview runPreviewRow
		if err := r.locking(tx).Select("id").Where("id = ? AND status = ?", s.PreviewID, domain.PreviewReady).
			Take(&preview).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return errors.New("preview is not ready")
			}
			return err
		}
		return upsert(tx, "preview_sessions", map[string]any{
			"id": s.ID, "preview_id": s.PreviewID, "token_hash": s.TokenHash, "backend_url": s.BackendURL,
			"expires_at": timePtr(s.ExpiresAt), "created_at": timePtr(s.CreatedAt),
			"last_accessed_at": timePtr(s.LastAccessedAt), "revoked_at": timePtr(s.RevokedAt),
		})
	})
}

func (r *PreviewsRepo) PreviewSessionByTokenHash(hash string) (domain.PreviewSession, bool) {
	var row previewSessionRow
	if err := r.DB.Where("token_hash = ?", hash).Take(&row).Error; err != nil {
		return domain.PreviewSession{}, false
	}
	return sessionFromRow(row), true
}

func (r *PreviewsRepo) PreviewSession(id string) (domain.PreviewSession, bool) {
	var row previewSessionRow
	if err := r.DB.Where("id = ?", id).Take(&row).Error; err != nil {
		return domain.PreviewSession{}, false
	}
	return sessionFromRow(row), true
}

func (r *PreviewsRepo) RevokePreviewSession(id string, now time.Time) error {
	return revokePreviewSession(r.DB.Where("id = ?", id), now)
}

func (r *PreviewsRepo) RevokePreviewSessionForPreview(previewID, id string, now time.Time) error {
	return revokePreviewSession(r.DB.Where("id = ? AND preview_id = ?", id, previewID), now)
}

func revokePreviewSession(query *gorm.DB, now time.Time) error {
	return query.Model(&previewSessionRow{}).Update("revoked_at", now).Error
}

func (r *PreviewsRepo) TouchPreviewSession(id string, expiresAt, accessedAt time.Time) error {
	return r.DB.Model(&previewSessionRow{}).Where("id = ?", id).Updates(map[string]any{
		"expires_at": timePtr(expiresAt), "last_accessed_at": timePtr(accessedAt),
	}).Error
}

func (r *PreviewsRepo) DeletePreview(id string) (domain.RunPreview, error) {
	return r.retirePreview(id, nil)
}

func (r *PreviewsRepo) ExpirePreview(id string, now time.Time) (domain.RunPreview, error) {
	now = now.UTC()
	return r.retirePreview(id, &now)
}

// Retire a preview and its sessions together. Read the current key under the
// row lock so reclamation never assumes the caller's cached bundle is current.
func (r *PreviewsRepo) retirePreview(id string, expiry *time.Time) (domain.RunPreview, error) {
	var detached domain.RunPreview
	err := r.DB.Transaction(func(tx *gorm.DB) error {
		var row runPreviewRow
		query := r.locking(tx.Where("id = ?", id))
		if expiry != nil {
			query = query.Where("status = ? AND expires_at <= ?", domain.PreviewReady, *expiry)
		}
		if err := query.Take(&row).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return nil
			}
			return err
		}
		detached = previewFromRow(row)
		if err := tx.Where("preview_id = ?", id).Delete(&previewSessionRow{}).Error; err != nil {
			return err
		}
		if expiry != nil {
			return tx.Model(&row).Updates(map[string]any{
				"status": domain.PreviewExpired, "storage_key": "", "updated_at": *expiry,
			}).Error
		}
		return tx.Delete(&row).Error
	})
	if err != nil {
		return domain.RunPreview{}, err
	}
	return detached, nil
}

func NewPreviewID(runID string) string {
	return domain.PreviewID(runID)
}

func (r *PreviewsRepo) CountReadyStorageKey(key string) (int64, error) {
	var n int64
	err := r.DB.Model(&runPreviewRow{}).
		Where("COALESCE(NULLIF(storage_key, ''), content_sha256) = ? AND status = ?", key, domain.PreviewReady).
		Count(&n).Error
	return n, err
}

func (r *PreviewsRepo) PutPreviewBlob(sha256Hex string, content []byte) error {
	sha256Hex = strings.ToLower(strings.TrimSpace(sha256Hex))
	if len(sha256Hex) != 64 {
		return fmt.Errorf("invalid preview blob sha256")
	}
	return putPreviewBlob(r.DB, sha256Hex, content, time.Now().UTC())
}

func putPreviewBlob(db *gorm.DB, sha256Hex string, content []byte, now time.Time) error {
	row := previewBlobRow{SHA256: sha256Hex, Content: content, Size: int64(len(content)), Created: &now}
	// An insert that does nothing on conflict may never lock the existing
	// blob. A no-op key update serializes both first use and deduplication
	// with reclamation while preserving the immutable byte content.
	return db.Clauses(clause.OnConflict{
		Columns:   []clause.Column{{Name: "sha256"}},
		DoUpdates: clause.AssignmentColumns([]string{"sha256"}),
	}).Create(&row).Error
}

func (r *PreviewsRepo) PreviewBlob(sha256Hex string) ([]byte, int64, bool) {
	var row previewBlobRow
	if err := r.DB.Where("sha256 = ?", strings.ToLower(strings.TrimSpace(sha256Hex))).Take(&row).Error; err != nil {
		return nil, 0, false
	}
	return row.Content, row.Size, true
}

func (r *PreviewsRepo) DeletePreviewBlob(sha256Hex string) error {
	key := strings.ToLower(strings.TrimSpace(sha256Hex))
	return r.DB.Transaction(func(tx *gorm.DB) error {
		var blob previewBlobRow
		if err := r.locking(tx.Select("sha256").Where("sha256 = ?", key)).Take(&blob).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return nil
			}
			return err
		}
		// A publisher must acquire this same blob row before it can commit a
		// ready reference. If the collector wins, publication reinserts it.
		var refs int64
		if err := tx.Model(&runPreviewRow{}).
			Where("status = ? AND LOWER(TRIM(COALESCE(NULLIF(storage_key, ''), content_sha256))) = ?", domain.PreviewReady, key).
			Count(&refs).Error; err != nil {
			return err
		}
		if refs > 0 {
			return nil
		}
		return tx.Delete(&blob).Error
	})
}

func PreviewNotFound(runID string) error {
	return fmt.Errorf("preview for run %s not found", runID)
}
