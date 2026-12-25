// Package spaceartifactstore defines the persistence contract for versioned
// artifacts attached to collaboration rooms.
package spaceartifactstore

import (
	"context"
	"errors"

	"agentflow/internal/domain"
)

var (
	ErrNotFound = errors.New("space artifact or room not found")
	ErrConflict = errors.New("产物已被其他人更新，请刷新后再保存")
)

// Store owns artifact state and the room authority for publishing to its
// timeline. Missing scoped reads return ErrNotFound. Revisions omits bodies.
type Store interface {
	ArtifactRoom(ctx context.Context, roomID string) (domain.ChatRoom, error)
	SpaceArtifacts(ctx context.Context, spaceID string) ([]domain.SpaceArtifact, error)
	SpaceArtifact(ctx context.Context, spaceID, id string) (domain.SpaceArtifact, error)
	SpaceArtifactRevisions(ctx context.Context, spaceID, id string) ([]domain.SpaceArtifact, error)
	SpaceArtifactRevision(ctx context.Context, spaceID, id string, version int) (domain.SpaceArtifact, error)

	// WriteSpaceArtifact commits the current artifact and its immutable
	// revision. A timeline announcement, when supplied, is committed with
	// both records and the room timestamp. baseVersion zero creates a new ID.
	WriteSpaceArtifact(ctx context.Context, projectID string, item domain.SpaceArtifact, baseVersion int, announcement *domain.ChatMessage) (domain.SpaceArtifact, error)
	DeleteSpaceArtifact(ctx context.Context, spaceID, id string) error
}
