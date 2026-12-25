// Package spacestore defines persistence for collaboration room registration,
// metadata and membership annotations.
package spacestore

import (
	"context"
	"errors"

	"agentflow/internal/domain"
)

var (
	ErrNotFound     = errors.New("room or attachment not found")
	ErrProject      = errors.New("project not found")
	ErrIssue        = errors.New("需求不存在或不属于这个项目")
	ErrMember       = errors.New("只能邀请项目成员，请先把 TA 加入项目")
	ErrIssueChanged = errors.New("会话关联的需求已变更，请刷新后重试")
)

type Registration struct {
	Room      domain.ChatRoom
	Summary   string
	IssueID   string
	Creator   *domain.SpaceMember
	Members   []domain.SpaceMember
	Milestone *domain.ChatMessage
}

type RegisteredSpace struct {
	Room    domain.ChatRoom
	Space   domain.RequirementSpace
	Members []domain.SpaceMember
	Created bool
}

type Change struct {
	Title, Summary  *string
	Pinned          *bool
	IssueID         string
	ExpectedIssueID *string
	LinkIfEmpty     bool
	LaneInputs      map[string][]domain.ArtifactRef
	Milestone       *domain.ChatMessage
}

// Store owns room registration, metadata and roster annotations. Room access
// follows project roles and is checked by the caller. SpaceForRoom projects
// legacy rooms without writing a registration.
type Store interface {
	SpaceRooms(ctx context.Context, projectID string) ([]domain.ChatRoom, error)
	SpaceForRoom(ctx context.Context, room domain.ChatRoom) (domain.RequirementSpace, error)
	RegisterSpace(ctx context.Context, registration Registration) (RegisteredSpace, error)
	ChangeSpace(ctx context.Context, projectID, roomID string, change Change) (domain.ChatRoom, domain.RequirementSpace, error)
	ListSpaceMembers(ctx context.Context, roomID string) ([]domain.SpaceMember, error)
	SetSpaceMember(ctx context.Context, projectID string, member domain.SpaceMember, invite *domain.ChatMessage) error
	RemoveSpaceMember(ctx context.Context, projectID, roomID string, userID int64) error
	SpaceAttachmentMessage(ctx context.Context, roomID, attachmentID string) (domain.ChatMessage, error)
}
