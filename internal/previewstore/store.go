// SPDX-License-Identifier: GPL-3.0-only
package previewstore

import (
	"context"
	"time"

	"agentflow/internal/domain"
)

// Blobs stores content-addressed preview archives.
type Blobs interface {
	PutPreviewBlob(sha256Hex string, content []byte) error
	PreviewBlob(sha256Hex string) ([]byte, int64, bool)
	DeletePreviewBlob(sha256Hex string) error
}

// Store owns archive metadata, workspace holds, and session persistence.
// Workers publish against the snapshot returned by the claim or upload lookup.
type Store interface {
	Blobs
	PutPreview(p domain.RunPreview) error
	ClaimPreviewArchive(id string, now, until time.Time) (domain.RunPreview, bool, error)
	PublishPreviewArchive(p domain.RunPreview, now time.Time) (bool, error)
	PublishPreviewArchiveWithBlob(ctx context.Context, p domain.RunPreview, content []byte, now time.Time) (bool, error)
	ClosePreviewArchive(expected domain.RunPreview, status, message string, now time.Time) (bool, error)
	Preview(id string) (domain.RunPreview, bool)
	PreviewByRun(runID string) (domain.RunPreview, bool)
	RunsAwaitingBuiltPreview() ([]string, error)
	PreviewsByStatus(status string) []domain.RunPreview
	ExpiredReadyPreviews(now time.Time) []domain.RunPreview
	MarkPreviewAccessed(id string, now time.Time) error
	UpdatePreviewBackendURL(id, backendURL string) error
	SetRunWorkspaceCleanupHold(runID string, until time.Time) error
	ClearRunWorkspaceCleanupHold(runID string) error
	PutPreviewSession(s domain.PreviewSession) error
	PreviewSessionByTokenHash(hash string) (domain.PreviewSession, bool)
	RevokePreviewSession(id string, now time.Time) error
	// RevokePreviewSessionForPreview ignores sessions outside this preview.
	RevokePreviewSessionForPreview(previewID, id string, now time.Time) error
	TouchPreviewSession(id string, expiresAt, accessedAt time.Time) error
	// Expire and delete return the row whose bundle was detached.
	ExpirePreview(id string, now time.Time) (domain.RunPreview, error)
	DeletePreview(id string) (domain.RunPreview, error)
	CountReadyStorageKey(key string) (int64, error)
}
