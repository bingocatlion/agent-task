// Package spacetimelinestore defines the collaboration room's thread and
// timeline persistence contract.
package spacetimelinestore

import (
	"context"
	"errors"

	"agentflow/internal/domain"
)

var (
	ErrNotFound      = errors.New("room or thread not found")
	ErrInvalidOrigin = errors.New("只能从主线消息开子线程")
	ErrInvalidRun    = errors.New("这个运行不是从当前会话派发的")
	ErrInvalidTitle  = errors.New("子线程标题需要 1 到 80 个字")
)

type ThreadSummary struct {
	domain.SpaceThread
	Count int `json:"count"`
}

// Store owns thread anchors and posts on the same room authority. Existing
// run and message anchors retain their thread ID. Thread pages contain the
// latest messages in chronological order, with an empty thread ID selecting
// the main timeline.
type Store interface {
	TimelineRoom(ctx context.Context, roomID string) (domain.ChatRoom, error)
	SpaceThreadSummaries(ctx context.Context, roomID string) ([]ThreadSummary, error)
	EnsureSpaceThread(ctx context.Context, projectID string, proposed domain.SpaceThread) (domain.SpaceThread, error)
	SpaceTimeline(ctx context.Context, roomID, threadID string, limit int) ([]domain.ChatMessage, error)
	SpaceDispatches(ctx context.Context, roomID string) ([]domain.ChatMessage, error)
	PostSpaceMessage(ctx context.Context, projectID string, msg domain.ChatMessage) (domain.ChatMessage, error)
}
