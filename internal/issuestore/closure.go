// SPDX-License-Identifier: GPL-3.0-only

package issuestore

import (
	"context"
	"errors"

	"agentflow/internal/domain"
)

var (
	ErrIssueReopenUnavailable = errors.New("工作项尚未完成交付，无需重新打开")
	ErrIssueReopenTracker     = errors.New("外部工作项仍处于关闭状态，请先在外部系统重新打开")
)

type ClosureActor struct {
	ID               int64
	Name             string
	PlatformAdmin    bool
	Login            string
	AllowlistedAdmin bool
}

type ClosureState struct {
	CanClose  bool
	CanReopen bool
}

// Closure manages just close and reopen. Implementations may support these
// commands without enabling execution-history deletion or scheduled dispatch.
type Closure interface {
	IssueClosureState(ctx context.Context, issue domain.Issue) (ClosureState, error)
	CloseExecutionIssue(ctx context.Context, issueID, projectID string, actor ClosureActor) (domain.Issue, error)
	ReopenExecutionIssue(ctx context.Context, issueID, projectID string, actor ClosureActor) (domain.Issue, error)
}
